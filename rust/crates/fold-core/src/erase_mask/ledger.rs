use rtdb_value::{id::{Iid, TableRef}, error::Result, coord::Version};
use serde::{Deserialize, Serialize};

/// One erase of a table: where it committed, and how many pages of the subjects it removed its source holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Erased {
    /// The erase transaction's version (engine audit A12).
    pub at: Version,
    pub pages: u32,
}

/// The ordered erase source: each erase of a table, and the subjects it removed, page by page in IID order.
#[async_trait::async_trait]
pub trait ErasedSource: Send + Sync {
    /// The erases of `table` in `(since, through]` in strictly increasing position order.
    /// Returns `None` if an erase becomes unreadable, so the table's tainted files wait.
    async fn erases(&self, table: &TableRef, since: Version, through: Version) -> Result<Option<Vec<Erased>>>;

    /// Page `page` of the subjects the erase at `at` removed from `table`, ascending, every IID of it above every IID
    /// of the page before.
    async fn subjects(&self, table: &TableRef, at: Version, page: u32) -> Result<Vec<Iid>>;
}

/// A source with no erases to offer: tainted files are left to a planner that has one.
pub struct NoErasures;

#[async_trait::async_trait]
impl ErasedSource for NoErasures {
    async fn erases(&self, _: &TableRef, _: Version, _: Version) -> Result<Option<Vec<Erased>>> { Ok(None) }
    async fn subjects(&self, _: &TableRef, _: Version, _: u32) -> Result<Vec<Iid>> { Ok(Vec::new()) }
}

/// The newest entry of each erase ledger of a lineage chain, by issuer, ascending; `None` for a ledger with no entry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerMark(pub Vec<([u8; 16], Option<u64>)>);

impl LedgerMark {
    /// The newest entry of `issuer`'s ledger this mark records; `None` where the ledger had none or the mark names no
    /// such issuer.
    pub fn newest(&self, issuer: [u8; 16]) -> Option<u64> {
        self.0.iter().find(|(db, _)| *db == issuer).and_then(|(_, newest)| *newest)
    }

    /// The older of two marks, ledger by ledger: what a root holding versions masked under either was masked under.
    pub fn earliest(&self, other: &Self) -> Self {
        let mut issuers: Vec<[u8; 16]> = self.0.iter().chain(&other.0).map(|(db, _)| *db).collect();
        issuers.sort_unstable();
        issuers.dedup();
        Self(issuers.into_iter().map(|db| (db, self.newest(db).min(other.newest(db)))).collect())
    }
}
