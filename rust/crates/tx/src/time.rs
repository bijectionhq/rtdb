//! Witnessed system-time assignment for appends (Pass G item 3, cross-pass X1).
//!
//! [`SystemTime`] has a constructor private to `rtdb-tx`, reachable only through [`assign`] from a keeper-witnessed
//! [`Witnessed`] interval and through [`SystemTime::from_persisted`] when decoding a persisted record.
//! No wall clock, monotonic tick, or skew bound reaches it; `assign` steps past an inherited predecessor instead of
//! waiting.

use rtdb_log::Witnessed;
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

/// The system-time coordinate of an append.
/// Guaranteed strictly addressable (`< Timestamp::MAX`) and strictly advancing past any predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SystemTime(Timestamp);

impl SystemTime {
    /// Decodes a persisted system time from a committed record (the predecessor or a follower's replay).
    pub fn from_persisted(timestamp: Timestamp) -> Result<Self> {
        if timestamp == Timestamp::MAX {
            return Err(exhausted());
        }
        Ok(Self(timestamp))
    }

    /// Converts once into the persisted timestamp representation.
    pub const fn into_persisted(self) -> Timestamp {
        self.0
    }

    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }
}

/// Assigns the system time of an append from the optional `predecessor` and a keeper-witnessed [`Witnessed`] interval.
///
/// The result is strictly greater than `predecessor` (if present), at least `witnessed.upper()`, and strictly below
/// `Timestamp::MAX`. When `witnessed.upper()` is at or below `predecessor`, `assign` steps past `predecessor` by one
/// microsecond instead of waiting or refusing.
pub fn assign(predecessor: Option<SystemTime>, witnessed: &Witnessed) -> Result<SystemTime> {
    let assigned = assign_micros(predecessor.map(|prev| prev.0.0), witnessed.upper().0)?;
    Ok(SystemTime(Timestamp(assigned)))
}

/// The verified automatic assignment (`verification/verus/system_time`, `system_time::assign`) with the witnessed
/// upper bound as its observation: the least addressable time at least `witnessed_upper` and after `predecessor`.
fn assign_micros(predecessor: Option<i64>, witnessed_upper: i64) -> Result<i64> {
    crate::system_time::assign(None, predecessor, crate::system_time::TimeReq::Observed(witnessed_upper))
        .map_err(|_| exhausted())
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TIME_OVERFLOW,
        "System time has no addressable assignment",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assign_micros_uses_witnessed_upper_when_ahead_of_predecessor() {
        assert_eq!(assign_micros(None, 500).unwrap(), 500);
        assert_eq!(assign_micros(None, i64::MIN).unwrap(), i64::MIN);
        assert_eq!(assign_micros(Some(499), 500).unwrap(), 500);
        assert_eq!(assign_micros(Some(100), 500).unwrap(), 500);
    }

    #[test]
    fn assign_micros_steps_past_predecessor_instead_of_waiting() {
        assert_eq!(assign_micros(Some(500), 500).unwrap(), 501);
        assert_eq!(assign_micros(Some(500), 100).unwrap(), 501);
        assert_eq!(assign_micros(Some(i64::MAX - 2), 0).unwrap(), i64::MAX - 1);
    }

    #[test]
    fn assign_micros_refuses_open_endpoint_and_overflow() {
        assert_eq!(assign_micros(None, i64::MAX).unwrap_err().code.name, "rtdb.value/time-overflow");
        assert_eq!(assign_micros(Some(i64::MAX - 1), 0).unwrap_err().code.name, "rtdb.value/time-overflow");
        assert_eq!(assign_micros(Some(i64::MAX), 0).unwrap_err().code.name, "rtdb.value/time-overflow");
    }

    #[test]
    fn from_persisted_rejects_open_endpoint_and_round_trips() {
        let st = SystemTime::from_persisted(Timestamp(42)).unwrap();
        assert_eq!(st.into_persisted(), Timestamp(42));
        assert_eq!(st.as_timestamp(), Timestamp(42));
        assert!(SystemTime::from_persisted(Timestamp::MAX).is_err());
    }
}
