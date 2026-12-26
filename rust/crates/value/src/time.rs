use crate::{error::{Anomaly, Result}, id::Iid, timestamp::Timestamp, coord::Version};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_op;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_position;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_cutoff;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod origin_bytes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod position_bytes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_rank;

pub use event_op::EventOp;
pub use event_order::NewestEvent;
pub use event_position::EventPosition;
use interval::IntervalParts;
pub use interval::{Interval, TemporalBounds};
pub use log_cutoff::TimedLogCutoff;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimedLogCutoff {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (before.0 > 0 && log_cutoff::names_a_certificate(certificate_sha256@)),
        out matches Ok(cutoff) ==> cutoff.parts() == (before.0, certificate_sha256@),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::TIMED_LOG_CUTOFF),
    ))]
    pub fn new(before: Timestamp, certificate_sha256: [u8; 32]) -> Result<Self> {
        Self::certified(before, certificate_sha256, uncertified_cutoff)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::TIMED_LOG_CUTOFF)))]
fn uncertified_cutoff() -> Anomaly {
    Anomaly::from_code(crate::errors::TIMED_LOG_CUTOFF, "A timed log cutoff needs a positive time and exact certificate digest")
}

impl Interval {
    pub const ALL: Self = Self { lower: Timestamp::MIN, upper: Timestamp::MAX };
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Interval {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower.0 <= upper.0 ==> (out matches Ok(range) && range.ends() == (lower.0, upper.0)),
        lower.0 > upper.0 ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn new(lower: Timestamp, upper: Timestamp) -> Result<Self> { Self::ordered(lower, upper, reversed_range) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower <= upper ==> (out matches Ok(range) && range.ends() == (lower, upper)),
        lower > upper ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn from_micros(lower: i64, upper: i64) -> Result<Self> { Self::new(Timestamp(lower), Timestamp(upper)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        at.0 < i64::MAX ==> (out matches Ok(range) && range.ends().0 == at.0 && range.ends().1 == at.0 + 1),
        at.0 == i64::MAX ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::TIME_OVERFLOW)),
    ))]
    pub fn at(at: Timestamp) -> Result<Self> {
        match at.next() {
            Ok(end) => Self::new(at, end),
            Err(refusal) => Err(refusal),
        }
    }

    /// The times from `lower` through `inclusive_upper`. The last timestamp is the unbounded end, so it stays the bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let end = if inclusive_upper.0 < i64::MAX { inclusive_upper.0 + 1 } else { i64::MAX as int };
        &&& lower.0 <= end ==> (out matches Ok(range) && range.ends().0 == lower.0 && range.ends().1 == end)
        &&& lower.0 > end ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE))
    })))]
    pub fn between(lower: Timestamp, inclusive_upper: Timestamp) -> Result<Self> {
        Self::new(lower, inclusive_upper.following_or_last())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)))]
fn reversed_range() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TEMPORAL_RANGE, "Temporal range must have lower <= upper")
}

impl TryFrom<IntervalParts> for Interval {
    type Error = Anomaly;
    fn try_from(parts: IntervalParts) -> Result<Self> { Self::new(parts.lower, parts.upper) }
}
impl From<Interval> for IntervalParts {
    fn from(value: Interval) -> Self { Self { lower: value.lower, upper: value.upper } }
}
impl Default for Interval { fn default() -> Self { Self::ALL } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventPosition {
    pub const WIDTH: i32 = 16;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == position_bytes::position_spec(self.transaction.0, self.ordinal),
    ))]
    pub fn to_bytes(self) -> [u8; Self::WIDTH as usize] {
        position_bytes::encode(self.transaction.0, self.ordinal)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        position_bytes::position_spec(out.transaction.0, out.ordinal) == bytes@,
    ))]
    pub fn from_bytes(bytes: [u8; Self::WIDTH as usize]) -> Self {
        let (transaction, ordinal) = position_bytes::decode(bytes);
        Self { transaction: crate::position::TxId(transaction), ordinal }
    }
}


#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct EventHeader {
    pub position: Option<EventPosition>,
    pub iid: Iid,
    pub system_from: Timestamp,
    pub commit_position: u32,
    pub valid_time: Interval,
    pub op: EventOp,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventHeader {
    /// Partition-local order. Reserve bucket zero for unpositioned commits.
    /// All 2^64 signed transaction IDs and all 2^64 ordinals remain distinct.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == self.system_from,
        self.position is None ==> out.1.0 == 0 && out.1.1 == self.commit_position,
        self.position matches Some(at) ==> out.1.0 == 1 + (at.transaction.0 as int - i64::MIN) && out.1.1 == at.ordinal,
    ))]
    pub fn precedence(self) -> (Timestamp, (u128, u64)) {
        self.version().precedence()
    }

    /// Its order among the events of its system time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out == self.commit_position,
        self.position matches Some(at) ==> out == at.ordinal,
    ))]
    pub fn ordinal(self) -> u64 { self.version().ordinal() }
}

impl EventHeader {
    /// Where it stands in a read of several pages, given the rank of its source, its row there and its page.
    pub fn rank(self, (source, row, page): (usize, usize, usize)) -> row_rank::RowRank {
        let (system_from, order) = self.precedence();
        time_step::row_rank(self.iid.0, system_from.0, order, source, row, page)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventHeader {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.iid == self.iid, out.system_from == self.system_from,
        out.position == self.position, out.commit_position == self.commit_position,
    ))]
    pub fn version(self) -> RowVersion {
        RowVersion { iid: self.iid, system_from: self.system_from, position: self.position, commit_position: self.commit_position }
    }

    /// Whether `key`'s transaction wrote this event: its position names that
    /// transaction, and its system time is that transaction's. Tied
    /// transactions share a system time, so only the position tells one from
    /// its twin (T7). The transaction buffer positions every staged event.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.position matches Some(at) && at.transaction.0 == key.tx_id.0 && self.system_from.0 == key.system_time.0),
    ))]
    pub fn written_in(self, key: crate::position::TransactionKey) -> bool {
        EventPosition::written_in(self.position, self.system_from, key)
    }
}

/// A version's logical identity within a table and transaction history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowVersion {
    pub iid: Iid,
    pub system_from: Timestamp,
    pub position: Option<EventPosition>,
    pub commit_position: u32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowVersion {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == self.system_from,
        self.position is None ==> out.1.0 == 0 && out.1.1 == self.commit_position,
        self.position matches Some(at) ==> out.1.0 == 1 + (at.transaction.0 as int - i64::MIN) && out.1.1 == at.ordinal,
    ))]
    fn precedence(self) -> (Timestamp, (u128, u64)) {
        let position = EventPosition::coordinates(self.position);
        event_order::precedence(self.system_from, position, self.commit_position)
    }

    /// The transaction version, or zero when the source has no recorded transaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out.0 == 0,
        self.position matches Some(at) ==> out.0 == if at.transaction.0 > 0 { at.transaction.0 as int } else { 0 },
    ))]
    pub fn transaction_version(self) -> Version {
        #[allow(clippy::manual_map, reason = "The contract follows both position variants.")]
        let transaction = match self.position { Some(at) => Some(at.transaction.0), None => None };
        Version(event_order::transaction_version(transaction))
    }

    /// Its order among the events of its system time: the position's ordinal, or the commit position of an event
    /// written with none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out == self.commit_position,
        self.position matches Some(at) ==> out == at.ordinal,
    ))]
    pub fn ordinal(self) -> u64 {
        let (_, (_, ordinal)) = self.precedence();
        ordinal
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EventOrigin(pub [u8; 32]);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventOrigin {
    pub const WIDTH: i32 = 32;

    /// The event `ordinal` of the commit `commit`, whose rows the L0 trie of the tail ending at `source` holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0@ == origin_bytes::origin_spec(commit@, ordinal, source.0),
    ))]
    pub fn at(commit: [u8; 16], ordinal: u64, source: Version) -> Self {
        Self(origin_bytes::encode(commit, ordinal, source.0))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == crate::big_endian::value(self.0@.skip(16))))]
    pub fn ordinal(self) -> u64 {
        origin_bytes::ordinal(self.0)
    }

    /// The tail position of the L0 trie the event was first flushed into.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == crate::big_endian::value(self.0@.skip(24))))]
    pub fn source(self) -> Version {
        Version(origin_bytes::source(self.0))
    }
}

#[cfg(test)]
mod timed_log_cutoff_tests {
    use super::*;

    #[test]
    fn timed_log_cutoff_requires_positive_time_and_nonzero_certificate() {
        let before = Timestamp(1);
        let certificate = [7; 32];
        let cutoff = TimedLogCutoff::new(before, certificate).unwrap();
        assert_eq!(cutoff.before(), before);
        assert_eq!(cutoff.certificate_sha256(), certificate);
        assert!(TimedLogCutoff::new(Timestamp(0), certificate).is_err());
        assert!(TimedLogCutoff::new(Timestamp(-1), certificate).is_err());
        assert_eq!(TimedLogCutoff::new(before, [0; 32]).unwrap_err().code.name, "rtdb.owned/timed-log-cutoff");
    }
}

#[cfg(test)]
#[test]
fn merged_rank_preserves_every_id_byte_and_the_page_tie_breakers() {
    for bit in 0..128 {
        let id = 1_u128 << bit;
        let rank = time_step::row_rank(id.to_be_bytes(), -1, (3, 5), 7, 11, 13);
        assert_eq!(rank, (id, -1, (3, 5), 7, 11, 13));
    }
}
