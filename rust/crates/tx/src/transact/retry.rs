use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};

pub const BOUNDED_RETRY: &str = "transact.bounded-retry";

const LIFETIME_MICROS: i64 = 30 * 60 * 1_000_000;
pub(super) const NAMESPACE: [u8; 32] = [
    0x88, 0xd8, 0x9f, 0x19, 0x1a, 0xba, 0x8f, 0x79, 0x07, 0x67, 0x39, 0xdd, 0xa8, 0x9c, 0x78, 0xdc,
    0x8d, 0xe8, 0xa6, 0x48, 0xd4, 0xfe, 0x08, 0x40, 0xcc, 0x3c, 0xda, 0x6a, 0x50, 0xbc, 0xbf, 0xe0,
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReceiptMode {
    Durable,
    Bounded,
}

impl ReceiptMode {
    pub fn namespace(self) -> Option<[u8; 32]> {
        (self == Self::Bounded).then_some(NAMESPACE)
    }

    pub(super) fn require_open(self, key: &[u8], now: Timestamp) -> Result<()> {
        if self == Self::Bounded { RetryDeadline::from_key(key)?.require_open(now)?; }
        Ok(())
    }

    pub fn check_clock(self, key: &[u8], durable: Timestamp, observed: Timestamp, drift_micros: i64) -> Result<()> {
        if self == Self::Durable { return Ok(()); }
        let deadline = RetryDeadline::from_key(key)?;
        deadline.require_open(durable.max(Timestamp(observed.0.saturating_sub(drift_micros))))?;
        if Timestamp(observed.0.saturating_add(drift_micros)) >= deadline.0 {
            return Err(clock_uncertain());
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct RetryDeadline(Timestamp);

impl RetryDeadline {
    pub(super) fn from_key(key: &[u8]) -> Result<Self> {
        let (deadline, nonce) = key.split_first_chunk::<8>().ok_or_else(invalid_key)?;
        let deadline = i64::from_be_bytes(*deadline);
        if deadline <= 0 || !(16..=56).contains(&nonce.len()) { return Err(invalid_key()); }
        Ok(Self(Timestamp(deadline)))
    }

    pub(super) fn require_open(self, now: Timestamp) -> Result<()> {
        if now >= self.0 {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/retry-expired", "The bounded retry deadline has passed"));
        }
        Ok(())
    }

    pub(super) fn require_stageable(self, proposed: Timestamp) -> Result<()> {
        if proposed >= self.0 { return Err(clock_uncertain()); }
        Ok(())
    }

    pub(super) fn admit(self, now: Timestamp) -> Result<()> {
        self.require_open(now)?;
        if self.0.0 > now.0.saturating_add(LIFETIME_MICROS) { return Err(invalid_key()); }
        Ok(())
    }
}

fn clock_uncertain() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/retry-clock-uncertain", "The writer clock has not resolved the bounded retry deadline")
}

fn invalid_key() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/invalid-bounded-retry-key",
        "A bounded retry key must include an eight-byte microsecond deadline in the next thirty minutes and at least sixteen nonce bytes",
    )
}
