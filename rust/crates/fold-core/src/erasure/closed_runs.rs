//! The closed units that left the memory, as the masks of a database hold them.

use std::{fmt::Debug, pin::Pin, sync::Arc};

use rtdb_value::error::Result;

/// The open runs of one ledger, with the count of entries that the same reading of the ledger relied on.
pub trait RunsOfUnits: Debug + Send + Sync {
    /// The position of the last entry that they hold.
    fn through(&self) -> u64;

    /// Whether a filter admits `unit`. A "no" is always right.
    fn admits(&self, unit: &[u8; 32]) -> bool;

    /// Whether one of them holds `unit`. This reads a page. An error says that nobody knows.
    fn holds<'a>(&'a self, unit: &'a [u8; 32]) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>>;
}

/// The runs that the masks ask. Two are equal where they reach the same entry.
#[derive(Clone, Debug)]
pub(super) struct Asked(pub(super) Arc<dyn RunsOfUnits>);

impl PartialEq for Asked {
    fn eq(&self, other: &Self) -> bool { self.0.through() == other.0.through() }
}

impl Eq for Asked {}
