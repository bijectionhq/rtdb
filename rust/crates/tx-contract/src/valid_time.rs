use rtdb_value::time::Interval;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod written;
pub use span::{expires_at, least_start, lives_until};
pub use written::{ValidTime, ValidTimeBound, Written, written};

impl From<Interval> for ValidTime {
    fn from(interval: Interval) -> Self { Self::Literal(interval) }
}
