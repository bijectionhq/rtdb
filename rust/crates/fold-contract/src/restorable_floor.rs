//! The inclusive restore boundary of a database.

/// The oldest version that a restore may name, and its commit time where it is known.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestorableFloor {
    pub position: u64,
    pub time_micros: Option<i64>,
}
