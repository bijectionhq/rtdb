use rtdb_value::{error::Result, time::Interval};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod written;
pub(crate) use span::{expires_at, least_start, lives_until};
pub use written::{ValidTime, ValidTimeBound, Written, written};

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(valid) ==> written::named(Some(valid)) == (from, to),
        match (from, to) {
            (ValidTimeBound::Instant(lo), ValidTimeBound::Instant(hi)) => {
                if lo.0 <= hi.0 {
                    out matches Ok(ValidTime::Literal(interval)) && interval.ends() == (lo.0, hi.0)
                } else {
                    out matches Err(reason) && reason.raised_by(rtdb_value::errors::INVALID_TEMPORAL_RANGE)
                }
            },
            _ => out == Ok(Self::Relative { from, to }),
        },
    ))]
    pub fn new(from: ValidTimeBound, to: ValidTimeBound) -> Result<Self> {
        match (from, to) {
            (ValidTimeBound::Instant(from), ValidTimeBound::Instant(to)) => {
                match Interval::new(from, to) {
                    Ok(interval) => Ok(Self::Literal(interval)),
                    Err(reason) => Err(reason),
                }
            }
            (from, to) => Ok(Self::Relative { from, to }),
        }
    }
}

impl From<Interval> for ValidTime {
    fn from(interval: Interval) -> Self { Self::Literal(interval) }
}
