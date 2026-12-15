use rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidTime {
    Literal(Interval),
    Relative { from: ValidTimeBound, to: ValidTimeBound },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidTimeBound {
    Instant(Timestamp),
    TransactionMicros(i64),
}

impl ValidTime {
    pub fn new(from: ValidTimeBound, to: ValidTimeBound) -> Result<Self> {
        match (from, to) {
            (ValidTimeBound::Instant(from), ValidTimeBound::Instant(to)) => {
                Ok(Self::Literal(Interval::new(from, to)?))
            }
            (from, to) => Ok(Self::Relative { from, to }),
        }
    }

    pub fn resolve(self, time: Timestamp) -> Result<Interval> {
        let bound = |bound| match bound {
            ValidTimeBound::Instant(at) => Ok(at),
            ValidTimeBound::TransactionMicros(offset) => time.0.checked_add(offset).map(Timestamp).ok_or_else(|| {
                Anomaly::from_code(crate::errors::INVALID_VALID_TIME, "The transaction-relative valid time is out of range")
            }),
        };
        match self {
            Self::Literal(interval) => Ok(interval),
            Self::Relative { from, to } => Interval::new(bound(from)?, bound(to)?),
        }
    }

    pub fn is_literal(self) -> bool { matches!(self, Self::Literal(_)) }
}

impl From<Interval> for ValidTime {
    fn from(interval: Interval) -> Self { Self::Literal(interval) }
}
