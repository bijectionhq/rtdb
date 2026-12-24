//! The closed units that left the memory, as the masks of a database hold them.

use std::{fmt::Debug, sync::Arc};

/// The open runs of one ledger, with the count of entries that the same reading of the ledger relied on.
pub trait RunsOfUnits: Debug + Send + Sync {
    /// The position of the last entry that they hold.
    fn through(&self) -> u64;

    /// Whether a filter admits `unit`. A "no" is always right.
    fn admits(&self, unit: &[u8; 32]) -> bool;

    /// Whether one of them holds `unit`, where its page was read already. This never waits. `None` says that the page is being
    /// fetched beside the caller, or that there is no room for one more fetch: refuse, and ask again.
    fn ask(&self, unit: &[u8; 32]) -> Option<bool>;
}

/// The runs that the masks ask. Two are equal where they reach the same entry.
#[derive(Clone, Debug)]
pub(super) struct Asked(pub(super) Arc<dyn RunsOfUnits>);

impl PartialEq for Asked {
    fn eq(&self, other: &Self) -> bool { self.0.through() == other.0.through() }
}

impl Eq for Asked {}
