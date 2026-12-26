//! The closed units that left the memory, as the masks of a database hold them.

use std::{fmt::Debug, future::Future, pin::Pin, sync::Arc};

/// Whether a unit is closed, once its page was read. `None` says that it could not be read.
pub type ReadingPage<'a> = Pin<Box<dyn Future<Output = Option<bool>> + Send + 'a>>;

/// The open runs of one ledger, with the count of entries that the same reading of the ledger relied on.
pub trait RunsOfUnits: Debug + Send + Sync {
    /// The database whose ledger it is.
    fn issuer(&self) -> [u8; 16];

    /// The position of the last entry that they hold.
    fn through(&self) -> u64;

    /// Whether a filter admits `unit`. A "no" is always right.
    fn admits(&self, unit: &[u8; 32]) -> bool;

    /// Whether one of them holds `unit`, where its page was read already. This never waits. `None` says that the page is being
    /// fetched beside the caller, or that there is no room for one more fetch: refuse, and ask again.
    fn ask(&self, unit: &[u8; 32]) -> Option<bool>;

    /// What an earlier question about `unit` left here. This never waits, and it starts nothing.
    fn kept(&self, unit: &[u8; 32]) -> Option<bool>;

    /// Reads the page of `unit` on the task of the caller, once for all who read it now. Whoever goes on after another one stopped
    /// takes the read over, so nobody waits for a task that has ended.
    fn read(&self, unit: [u8; 32]) -> ReadingPage<'_>;
}

/// The runs that the masks ask. Two are equal where they reach the same entry.
#[derive(Clone, Debug)]
pub(super) struct Asked(pub(super) Arc<dyn RunsOfUnits>);

impl PartialEq for Asked {
    fn eq(&self, other: &Self) -> bool {
        super::closes_step::same_coverage(self.0.through(), other.0.through())
    }
}

impl Eq for Asked {}
