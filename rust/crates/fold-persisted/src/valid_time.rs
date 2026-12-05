use serde::{Deserialize, Serialize};
use rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidTime {
    Literal(Interval),
    Relative { from: ValidTimeBound, to: ValidTimeBound },
}

// JSON writes a valid time untagged; a binary encoding cannot tell the two shapes apart, so there it names the variant.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum UntaggedValidTime {
    Literal(Interval),
    Relative { from: ValidTimeBound, to: ValidTimeBound },
}

#[derive(Serialize, Deserialize)]
#[serde(rename = "ValidTime")]
enum TaggedValidTime {
    Literal(Interval),
    Relative { from: ValidTimeBound, to: ValidTimeBound },
}

impl Serialize for ValidTime {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match (serializer.is_human_readable(), *self) {
            (true, Self::Literal(valid)) => UntaggedValidTime::Literal(valid).serialize(serializer),
            (true, Self::Relative { from, to }) => UntaggedValidTime::Relative { from, to }.serialize(serializer),
            (false, Self::Literal(valid)) => TaggedValidTime::Literal(valid).serialize(serializer),
            (false, Self::Relative { from, to }) => TaggedValidTime::Relative { from, to }.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ValidTime {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Ok(if deserializer.is_human_readable() {
            match UntaggedValidTime::deserialize(deserializer)? {
                UntaggedValidTime::Literal(valid) => Self::Literal(valid),
                UntaggedValidTime::Relative { from, to } => Self::Relative { from, to },
            }
        } else {
            match TaggedValidTime::deserialize(deserializer)? {
                TaggedValidTime::Literal(valid) => Self::Literal(valid),
                TaggedValidTime::Relative { from, to } => Self::Relative { from, to },
            }
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
                Anomaly::incorrect("rtdb/invalid-valid-time", "The transaction-relative valid time is out of range")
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
