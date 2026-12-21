use crate::{error::{Anomaly, Result}, id::Iid, timestamp::Timestamp, interval_step, coord::Version};
use serde::{Deserialize, Serialize};

mod event_order;

/// Exclusive log cutoff bound to the exact clock certificate that authorized it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimedLogCutoff {
    before: Timestamp,
    certificate_sha256: [u8; 32],
}

impl TimedLogCutoff {
    pub fn new(before: Timestamp, certificate_sha256: [u8; 32]) -> Result<Self> {
        if before.0 <= 0 || certificate_sha256 == [0; 32] {
            return Err(Anomaly::from_code(crate::errors::TIMED_LOG_CUTOFF, "A timed log cutoff needs a positive time and exact certificate digest"));
        }
        Ok(Self { before, certificate_sha256 })
    }

    pub fn before(self) -> Timestamp { self.before }
    pub fn certificate_sha256(self) -> [u8; 32] { self.certificate_sha256 }
}

/// A half-open interval in microseconds; equal bounds denote an empty range.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "IntervalParts", into = "IntervalParts")]
pub struct Interval { lower: Timestamp, upper: Timestamp }

#[derive(Serialize, Deserialize)]
struct IntervalParts { lower: Timestamp, upper: Timestamp }

impl Interval {
    pub const ALL: Self = Self { lower: Timestamp::MIN, upper: Timestamp::MAX };

    pub fn new(lower: Timestamp, upper: Timestamp) -> Result<Self> {
        if lower > upper {
            return Err(Anomaly::from_code(crate::errors::INVALID_TEMPORAL_RANGE, "Temporal range must have lower <= upper"));
        }
        Ok(Self { lower, upper })
    }
    pub fn from_micros(lower: i64, upper: i64) -> Result<Self> { Self::new(Timestamp(lower), Timestamp(upper)) }
    pub fn at(at: Timestamp) -> Result<Self> { Self::new(at, at.next()?) }
    pub fn between(lower: Timestamp, inclusive_upper: Timestamp) -> Result<Self> {
        Self::new(lower, if inclusive_upper == Timestamp::MAX { inclusive_upper } else { inclusive_upper.next()? })
    }
    pub fn lower(self) -> Timestamp { self.lower }
    pub fn upper(self) -> Timestamp { self.upper }
    pub fn is_empty(self) -> bool { self.lower == self.upper }
    pub fn contains(self, time: Timestamp) -> bool { self.lower <= time && time < self.upper }
    pub fn is_point(self) -> bool { self.lower.0.checked_add(1) == Some(self.upper.0) }
    pub fn intersects(self, other: Self) -> bool {
        self.intersection(other).is_some()
    }
    pub fn intersection(self, other: Self) -> Option<Self> {
        interval_step::intersect(self.endpoints(), other.endpoints())
            .map(|(lower, upper)| Self { lower: Timestamp(lower), upper: Timestamp(upper) })
    }
    fn endpoints(self) -> (i64, i64) { (self.lower.0, self.upper.0) }
}

impl TryFrom<IntervalParts> for Interval {
    type Error = Anomaly;
    fn try_from(parts: IntervalParts) -> Result<Self> { Self::new(parts.lower, parts.upper) }
}
impl From<Interval> for IntervalParts {
    fn from(value: Interval) -> Self { Self { lower: value.lower, upper: value.upper } }
}
impl Default for Interval { fn default() -> Self { Self::ALL } }

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemporalBounds { pub valid_time: Interval, pub system_time: Interval }

impl TemporalBounds {
    pub fn intersects(self, other: Self) -> bool {
        self.valid_time.intersects(other.valid_time) && self.system_time.intersects(other.system_time)
    }

    /// Admits a history fragment that overlaps both requested axes, optionally clipping its valid time.
    pub fn admit_fragment(self, fragment: Self, clamp_valid: bool) -> Option<Self> {
        let (lower, upper) = interval_step::admit_fragment(
            fragment.valid_time.endpoints(), fragment.system_time.endpoints(),
            self.valid_time.endpoints(), self.system_time.endpoints(), clamp_valid,
        )?;
        Some(Self { valid_time: Interval { lower: Timestamp(lower), upper: Timestamp(upper) }, system_time: fragment.system_time })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EventOp {
    Put,
    Delete,
    Erase,
    /// The payload-free image of one original owned assertion.
    Redacted,
}

/// Position within the partition history. The enclosing catalog or replica
/// record authenticates the history and partition to which this belongs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EventPosition {
    pub transaction: crate::position::TxId,
    pub ordinal: u64,
}

impl EventPosition {
    pub const WIDTH: i32 = 16;

    pub fn to_bytes(self) -> [u8; Self::WIDTH as usize] {
        let mut bytes = [0; Self::WIDTH as usize];
        bytes[..8].copy_from_slice(&self.transaction.0.to_be_bytes());
        bytes[8..].copy_from_slice(&self.ordinal.to_be_bytes());
        bytes
    }

    pub fn from_bytes(bytes: [u8; Self::WIDTH as usize]) -> Self {
        let (transaction, ordinal) = bytes.split_first_chunk::<8>().expect("fixed position width");
        Self {
            transaction: crate::position::TxId(i64::from_be_bytes(*transaction)),
            ordinal: u64::from_be_bytes(ordinal.try_into().expect("fixed ordinal width")),
        }
    }
}




#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventHeader {
    pub position: Option<EventPosition>,
    pub iid: Iid,
    pub system_from: Timestamp,
    pub commit_position: u32,
    pub valid_time: Interval,
    pub op: EventOp,
}

impl EventHeader {
    /// Partition-local order. Reserve bucket zero for unpositioned commits.
    /// All 2^64 signed transaction IDs and all 2^64 ordinals remain distinct.
    pub fn precedence(self) -> (Timestamp, (u128, u64)) {
        self.version().precedence()
    }

    /// Its order among the events of its system time.
    pub fn ordinal(self) -> u64 { self.version().ordinal() }

    pub fn version(self) -> RowVersion {
        RowVersion { iid: self.iid, system_from: self.system_from, position: self.position, commit_position: self.commit_position }
    }

    /// Whether `key`'s transaction wrote this event: its position names that
    /// transaction, and its system time is that transaction's. Tied
    /// transactions share a system time, so only the position tells one from
    /// its twin (T7). The transaction buffer positions every staged event.
    pub fn written_in(self, key: crate::position::TransactionKey) -> bool {
        self.position.is_some_and(|position| position.transaction == key.tx_id)
            && self.system_from == key.system_time
    }
}

/// A version's logical identity within a table and transaction history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowVersion {
    pub iid: Iid,
    pub system_from: Timestamp,
    pub position: Option<EventPosition>,
    pub commit_position: u32,
}

impl RowVersion {
    fn precedence(self) -> (Timestamp, (u128, u64)) {
        let position = self.position.map(|p| (p.transaction.0, p.ordinal));
        event_order::precedence(self.system_from, position, self.commit_position)
    }

    /// The transaction version, or zero when the source has no recorded transaction.
    pub fn transaction_version(self) -> Version {
        Version(event_order::transaction_version(self.position.map(|p| p.transaction.0)))
    }

    /// Its order among the events of its system time: the position's ordinal, or the commit position of an event
    /// written with none.
    pub fn ordinal(self) -> u64 {
        let (_, (_, ordinal)) = self.precedence();
        ordinal
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct EventOrigin(pub [u8; 32]);

impl EventOrigin {
    pub fn new_commit() -> [u8; 16] { *uuid::Uuid::new_v4().as_bytes() }

    pub const WIDTH: i32 = 32;

    /// The event `ordinal` of the commit `commit`, whose rows the L0 trie of the tail ending at `source` holds.
    pub fn at(commit: [u8; 16], ordinal: u64, source: Version) -> Self {
        let mut value = [0; 32];
        value[..16].copy_from_slice(&commit);
        value[16..24].copy_from_slice(&ordinal.to_be_bytes());
        value[24..].copy_from_slice(&source.0.to_be_bytes());
        Self(value)
    }

    pub fn ordinal(self) -> u64 {
        u64::from_be_bytes(self.0[16..24].try_into().expect("event ordinal width"))
    }

    /// The tail position of the L0 trie the event was first flushed into.
    pub fn source(self) -> Version {
        Version(u64::from_be_bytes(self.0[24..].try_into().expect("event source width")))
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
        assert!(TimedLogCutoff::new(before, [0; 32]).is_err());
    }
}
