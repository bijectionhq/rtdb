//! Whether a writer holds the state that a replay of its own log reaches. For tests and the simulation.
//!
//! A writer folds the records that it decided itself, a follower and a recovery fold what the log holds. A difference found
//! here is found before a root names it.

use rtdb_fold_persisted::{catalog::roots::Catalogs, head::HeadState};
use rtdb_log::segment_log::SegmentLog;
use rtdb_value::error::Result;

use super::{Committed, Lsn};

/// What a state holds at its head. It is taken between two records and compared later, while the state goes on.
pub struct Served {
    through: Lsn,
    head: HeadState,
    /// The position of the erase whose notice is owed, and the newest erase that the head before it named.
    owed: Option<(u64, Option<u64>)>,
}

impl Committed {
    pub fn served(&self) -> Served {
        let owed = self.transactions.owed_notice().map(|owed| (owed.at().0, owed.before().map(|before| before.0)));
        Served { through: self.head, head: self.transactions.head().clone(), owed }
    }
}

impl Served {
    /// The parts that differ from a replay of `db_log` through the same position. The log is replayed twice: from the newest
    /// root, and from the beginning of the log through every root in it. The second one is left out where a root that it needs
    /// is collected already.
    ///
    /// The newest witness of the state itself is not compared: a replay takes it only from the records that it folded. The
    /// bound that the head folded is.
    pub async fn differences(
        &self, db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration,
    ) -> Result<Vec<String>> {
        let read = |end, previous| Committed::read_through(db_log, catalogs, receipt_retention, end, previous);
        let newest = read(self.through, None).await.map_err(super::ReplayError::into_anomaly)?;
        let mut found = self.unlike("the newest root", &newest)?;
        let begin = newest.log_floor.min(self.through);
        let whole = match read(begin, None).await {
            Ok(first) => read(self.through, Some(first)).await,
            refused => refused,
        };
        match whole.map_err(super::ReplayError::into_anomaly) {
            Ok(whole) => found.extend(self.unlike("the beginning of the log", &whole)?),
            Err(refused) if refused.code == rtdb_fold_persisted::errors::ROOT_COLLECTED => {}
            Err(refused) => return Err(refused),
        }
        Ok(found)
    }

    fn unlike(&self, opened: &str, replayed: &Committed) -> Result<Vec<String>> {
        let other = replayed.served();
        let mut parts = self.head.meta.differences(&other.head.meta)?;
        if self.through != other.through { parts.push("the end of the log".to_owned()); }
        if self.head.applied_version() != other.head.applied_version() { parts.push("the applied version".to_owned()); }
        let erases = |head: &HeadState| head.catalog().last_erases().collect::<std::collections::BTreeSet<_>>();
        if erases(&self.head) != erases(&other.head) { parts.push("the last erase of a table".to_owned()); }
        // A state that opened from a root above the erase owes no notice for it.
        if let (Some(own), Some(replayed)) = (self.owed, other.owed) && own != replayed {
            parts.push(format!("the owed erase: {own:?} and {replayed:?}"));
        }
        Ok(parts.into_iter().map(|part| format!("replayed from {opened}: {part}")).collect())
    }
}
