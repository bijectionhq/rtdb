//! The error and page vocabulary of RTDB's log readers and writers, over the head register and its segments.

use std::fmt;

use bytes::Bytes;

use crate::Lsn;

/// A committed slice of a database's history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The first position the history still holds.
    pub floor: Lsn,
    /// The highest position known committed when the page was read.
    pub head: Lsn,
    pub ended: bool,
    pub records: Vec<(Lsn, Bytes)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DbLogError {
    /// A successor writes the history.
    Fenced,
    /// Definite: the segment reached its lifetime and nothing of the batch was appended. The writer rolls onto a fresh
    /// segment before it appends again, and is never withdrawn.
    Expired,
    Conflict { head: Lsn },
    /// Below what the log retains: the first readable position is `base`.
    Trimmed { base: Lsn },
    TooLarge { max: usize },
    Full,
    /// Definite: nothing was accepted.
    Unauthorized,
    NotFound,
    Ended { size: Lsn },
    /// A mutation may have taken effect.
    Unavailable,
    /// Served data failed verification.
    Corrupted,
}

impl fmt::Display for DbLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, formatter)
    }
}

impl std::error::Error for DbLogError {}

pub type Result<T> = std::result::Result<T, DbLogError>;
