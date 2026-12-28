//! Whether a writer holds the state that a replay of its own log reaches. For tests and the simulation.
//!
//! A writer folds the records that it decided itself, a follower and a recovery fold what the log holds. A difference found
//! here is found before a root names it.

#[path = "compared_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compared_step;

use std::collections::BTreeSet;
use std::sync::Arc;

use super::ReplayCatalogs;
use rtdb_fold_persisted::{head::HeadState, persisted::{ReadKey, prefetch, replay_admission}};
use rtdb_log::segment_log::SegmentLog;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use super::{Committed, Lsn};

/// What a state holds at its head. It is taken between two records and compared later, while the state goes on.
pub struct Served {
    through: Lsn,
    head: HeadState,
    /// The position of the erase whose notice is owed, and the newest erase that the head before it named.
    owed: Option<compared_step::Notice>,
}

impl Committed {
    /// What is compared. Every part of the state is named here, so a new one is compared or has a reason why not.
    pub fn served(&self) -> Served {
        let Self {
            transactions, head,
            // The settings of the log and the process, its buffers and its readers.
            frame_facts: _, replication: _, head_extension: _, readable_schemas: _, wal_schemas: _, wal_emitted: _, erase_reader: _, buffers: _,
            // How far and from which image this state read its log. A replay from another root answers otherwise.
            floor: _, last_masking: _, log_floor: _, recorded_cut: _, forked: _, pending_fork: _, records: _, entry_sections: _, charges: _,
            stream_fixed: _, root: _, imported_digest: _, root_history: _, root_publishes: _, opened_before_publish: _,
            unrooted_publication: _, since_root: _, tail: _, consumed: _, opened: _, resident_frames: _, chain: _, prepared_census: _,
            // They move only with `head`, and each record is checked against them.
            epoch: _, standing: _, stream: _,
            // A pending cut is of the log's control records, and the witness is told at [`Served::differences`].
            cut: _, witnessed: _,
        } = self;
        let owed = transactions.owed_notice().map(|owed| (owed.at().0, owed.before().map(|before| before.0)));
        Served { through: *head, head: transactions.head().clone(), owed }
    }
}

impl Served {
    /// The parts that differ from a replay of `db_log` through the same position. The log is replayed twice: from the newest
    /// root, and from the beginning of the log through every root in it. The second one is left out where a root that it needs
    /// is collected already.
    ///
    /// Every version of every row is compared, by its meaning and not by the file or batch that holds it.
    ///
    /// The newest witness of the state itself is not compared: a replay from a root folds only the records above the root, so
    /// it knows an equal or an older one, or none. The bound that the head folded is compared, and it has to be equal.
    pub async fn differences(
        &self, db_log: &SegmentLog, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
    ) -> Result<Vec<String>> {
        let read = |end, previous| Committed::read_through(db_log, catalogs, receipt_retention, end, previous);
        let newest = read(self.through, None).await.map_err(super::ReplayError::into_anomaly)?;
        let mut found = self.unlike("the newest root", &newest).await?;
        let begin = Lsn(compared_step::replay_start(newest.log_floor.0, self.through.0));
        let whole = match read(begin, None).await {
            Ok(first) => read(self.through, Some(first)).await,
            refused => refused,
        };
        match whole.map_err(super::ReplayError::into_anomaly) {
            Ok(whole) => found.extend(self.unlike("the beginning of the log", &whole).await?),
            Err(refused) => compared_step::replay_failure(
                refused.code == rtdb_fold_persisted::errors::ROOT_COLLECTED, refused,
            )?,
        }
        Ok(found)
    }

    async fn unlike(&self, opened: &str, replayed: &Committed) -> Result<Vec<String>> {
        let other = replayed.served();
        let mut parts = self.head.meta.differences(&other.head.meta)?;
        self.compare_head(&other, &mut parts);
        for table in self.head.snapshot().tables().union(&other.head.snapshot().tables()) {
            let (own, replay) = (versions(&self.head, &replayed.buffers, table).await?, versions(&other.head, &replayed.buffers, table).await?);
            if let Some(part) = row_difference(table, &own, &replay) { parts.push(part); }
        }
        Ok(parts.into_iter().map(|part| format!("replayed from {opened}: {part}")).collect())
    }

    fn compare_head(&self, other: &Self, parts: &mut Vec<String>) {
        let position = |served: &Self| (served.through.0, served.head.applied_version().0);
        let erases = |head: &HeadState| head.catalog().last_erases().collect::<BTreeSet<_>>();
        let (end, applied, erased) = compared_step::head_differences(
            position(self), position(other), erases(&self.head) == erases(&other.head),
        );
        if end { parts.push("the end of the log".to_owned()); }
        if applied { parts.push("the applied version".to_owned()); }
        if erased { parts.push("the last erase of a table".to_owned()); }
        // A state that opened from a root above the erase owes no notice for it.
        if let Some((own, replayed)) = compared_step::conflict(self.owed, other.owed) {
            parts.push(format!("the owed erase: {own:?} and {replayed:?}"));
        }
    }
}

fn row_difference(table: &TableRef, own: &BTreeSet<String>, replay: &BTreeSet<String>) -> Option<String> {
    if own == replay { return None; }
    let extra: Vec<_> = own.difference(replay).collect();
    let missing: Vec<_> = replay.difference(own).collect();
    Some(format!("the rows of {table:?}: {} versions only here, as {:?}, and {} only in the replay, as {:?}",
        extra.len(), extra.first(), missing.len(), missing.first()))
}

/// Every version of every row of `table` at `head`, each told by what it says.
async fn versions(head: &HeadState, buffers: &Arc<BufferPool>, table: &TableRef) -> Result<BTreeSet<String>> {
    let every = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
    let reads = prefetch(head, buffers, &every, head.cut(), &mut replay_admission()?).await?;
    Ok(reads.range(table, &[], &[])?.iter().flat_map(|(key, events)| events.iter().map(move |event| {
        format!("{key:?} {:?}", (event.iid, event.system_from, event.commit_position, &event.valid_time, &event.operation))
    })).collect())
}

#[cfg(test)]
mod tests {
    use super::compared_step::{conflict, replay_failure, replay_start};

    #[test]
    fn only_jointly_owed_erases_are_compared() {
        let own = (5, Some(2));
        let other = (5, None);
        assert_eq!(conflict(Some(own), None), None);
        assert_eq!(conflict(Some(own), Some(own)), None);
        assert_eq!(conflict(Some(own), Some(other)), Some((own, other)));
        assert_eq!(replay_start(8, 3), 3);
        assert_eq!(replay_failure(false, 7), Err(7));
        assert_eq!(replay_failure(true, 7), Ok(()));
    }
}
