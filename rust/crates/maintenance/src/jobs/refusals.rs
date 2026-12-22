//! The files a rewrite could not account for, as the process that plans their database remembers them.
//!
//! A merge of the same file gives the same refusal, at the full cost of the merge, and while it is in the table's
//! roll-up nothing else rolls up. So the planner leaves the file out of every job, and the rest of the table goes on.
//! The file stays live and is read as before. It is tried again after [`RETRY`], which finds a worker whose code changed,
//! and a new process starts with no memory and tries it at once. The refusal is reported again after [`REPEAT`] for as
//! long as the catalog holds the file, and no longer.

use std::{collections::{BTreeMap, BTreeSet}, sync::Mutex, time::Duration};

use logkeeper_contract::effects::Tick;
use rtdb_value::{id::TableRef, object::ObjectName};
use uuid::Uuid;

use crate::failure::RefusedFile;

/// How long a refused file is left out of merges before one more job takes it.
pub(super) const RETRY: Duration = Duration::from_secs(3600);
/// The least time between two reports of one refused file.
pub(super) const REPEAT: Duration = Duration::from_secs(60);

struct Standing {
    refused: RefusedFile,
    retry_at: Tick,
    report_at: Tick,
}

/// Active: the refusals that stand, by database and file.
#[derive(Default)]
pub(super) struct Refusals(Mutex<BTreeMap<(Uuid, ObjectName), Standing>>);

/// What one planning pass takes from the refusals of its database.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Review {
    /// The files no job of the pass may take.
    pub withheld: BTreeSet<ObjectName>,
    /// The refusals to report again.
    pub due: Vec<RefusedFile>,
}

impl Refusals {
    fn held(&self) -> std::sync::MutexGuard<'_, BTreeMap<(Uuid, ObjectName), Standing>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Remembers a refusal the caller has just reported.
    pub(super) fn note(&self, name: ObjectName, refused: RefusedFile, now: Tick) {
        let standing = Standing { retry_at: now.saturating_add(RETRY), report_at: now.saturating_add(REPEAT), refused };
        self.held().insert((standing.refused.database, name), standing);
    }

    /// The tables of `database` with a refused file.
    pub(super) fn tables(&self, database: Uuid) -> BTreeSet<TableRef> {
        self.held().iter().filter(|((owner, _), _)| *owner == database).map(|(_, standing)| standing.refused.table.clone()).collect()
    }

    /// Forgets each refused file of `database` that is not in `live`, the files its catalog holds of
    /// [`Refusals::tables`], and gives what a plan at `now` does with the others. A file whose retry is due is not
    /// withheld from this one plan.
    pub(super) fn review(&self, database: Uuid, live: &BTreeSet<ObjectName>, now: Tick) -> Review {
        let mut review = Review::default();
        self.held().retain(|(owner, name), standing| {
            if *owner != database { return true; }
            if !live.contains(name) {
                tracing::info!(%database, table = %standing.refused.table, file = %standing.refused.file.file,
                    "A file a rewrite could not account for was merged or is gone");
                return false;
            }
            if standing.report_at <= now {
                standing.report_at = now.saturating_add(REPEAT);
                review.due.push(standing.refused.clone());
            }
            if standing.retry_at <= now {
                standing.retry_at = now.saturating_add(RETRY);
            } else {
                review.withheld.insert(*name);
            }
            true
        });
        review
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::effects::Monotonic as _;

    use super::*;
    use crate::failure::UnaccountedFile;

    const DATABASE: Uuid = Uuid::from_u128(1);

    fn name(sequence: u64) -> ObjectName {
        rtdb_value::object::PhysicalObjectName { database_id: Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence }.history_name()
    }

    fn refused(sequence: u64) -> RefusedFile {
        RefusedFile {
            database: DATABASE, table: TableRef::new("public", "docs"),
            file: UnaccountedFile { file: sequence.to_string(), trie: "l00-rc-b07".into(), recorded: Some(5), read: Some(4) },
        }
    }

    #[test]
    fn a_refused_file_is_withheld_reported_again_and_tried_again_until_the_catalog_no_longer_holds_it() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let live = BTreeSet::from([name(1), name(2)]);
        refusals.note(name(1), refused(1), start);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([TableRef::new("public", "docs")]));

        let withheld = BTreeSet::from([name(1)]);
        assert_eq!(refusals.review(DATABASE, &live, start), Review { withheld: withheld.clone(), due: Vec::new() });
        let later = start.saturating_add(REPEAT);
        assert_eq!(refusals.review(DATABASE, &live, later), Review { withheld: withheld.clone(), due: vec![refused(1)] });
        assert!(refusals.review(DATABASE, &live, later).due.is_empty(), "one report in each interval");

        let retry = start.saturating_add(RETRY);
        assert!(refusals.review(DATABASE, &live, retry).withheld.is_empty(), "one plan may take the file again");
        assert_eq!(refusals.review(DATABASE, &live, retry).withheld, withheld);

        assert_eq!(refusals.review(Uuid::from_u128(2), &BTreeSet::new(), retry), Review::default());
        assert!(!refusals.tables(DATABASE).is_empty(), "another database's plan forgets nothing");
        assert_eq!(refusals.review(DATABASE, &BTreeSet::from([name(2)]), retry), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
    }
}
