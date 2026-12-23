use rtdb_value::{error::Result, time::Interval};

mod written;
pub use written::{ValidTime, ValidTimeBound, Written, written};

impl ValidTime {
    pub fn new(from: ValidTimeBound, to: ValidTimeBound) -> Result<Self> {
        match (from, to) {
            (ValidTimeBound::Instant(from), ValidTimeBound::Instant(to)) => {
                Ok(Self::Literal(Interval::new(from, to)?))
            }
            (from, to) => Ok(Self::Relative { from, to }),
        }
    }

    pub fn is_literal(self) -> bool { matches!(self, Self::Literal(_)) }
}

impl From<Interval> for ValidTime {
    fn from(interval: Interval) -> Self { Self::Literal(interval) }
}
