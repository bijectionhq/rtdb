//! A pair of instants is checked at admission, while relative bounds wait for the commit.

use super::written::{ValidTime, ValidTimeBound};
#[cfg(verus_keep_ghost)]
use super::written;
use rtdb_value::{error::Result, time::Interval};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
