//! The error and page vocabulary of RTDB's journal readers and writers, over the head register and its segments.

use std::fmt;

use bytes::Bytes;

use crate::{Epoch, Lsn, Tenure};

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
pub enum JournalError {
    /// A newer epoch writes the history.
    Fenced { current: Epoch, tenure: Tenure },
    Conflict { head: Lsn },
    /// Below the history's floor: the first readable position is `floor`.
    Trimmed { floor: Lsn },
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

impl fmt::Display for JournalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, formatter)
    }
}

impl std::error::Error for JournalError {}

pub type Result<T> = std::result::Result<T, JournalError>;
