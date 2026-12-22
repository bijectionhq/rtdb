//! The files a rewrite could not account for, as the process that plans their database remembers them.
//!
//! A merge of the same file gives the same refusal, at the full cost of the merge, and while it is in the table's
//! roll-up nothing else rolls up. So the planner leaves the file out of every job, and the rest of the table goes on.
//! The file stays live and is read as before. The refusal is reported again after [`REPEAT`] for as long as the catalog
//! holds the file, and no longer.
//!
//! A refusal that gives the rows read of a file is of that file. One that gives none is of a whole rewrite, whose good
//! files it names too. So refused files are tried apart ([`crate::job`] picks the trials of a plan), each alone or with the
//! slot it must be rewritten with. After a refused trial its files wait [`RETRY`], which finds a worker whose code
//! changed. After a refusal of a whole rewrite the trials start at once, and each good file then leaves with its own.
//! Only a refusal spends a trial: one that was planned and not built stays due.
//!
//! Files can each pass alone and be refused together. Their rewrites have new names, so the next merge would take them all
//! again and be refused again. When a second whole rewrite of a table is refused and no refused trial explains the first, the
//! table is apart for [`RETRY`]: its files are rewritten alone or not at all. A new process has no memory and tries every
//! file at once.

use std::{collections::{BTreeMap, BTreeSet}, sync::Mutex, time::Duration};

use logkeeper_contract::effects::Tick;
use rtdb_value::{id::TableRef, object::ObjectName};
use uuid::Uuid;

use crate::{failure::RefusedFile, job::HeldFiles};

/// How long a file refused on trial is left out before it is tried again, how long a table stays apart, and how long a
/// refused whole rewrite is remembered.
pub(super) const RETRY: Duration = Duration::from_secs(3600);
/// The least time between two reports of one refused file.
pub(super) const REPEAT: Duration = Duration::from_secs(60);

struct Standing {
    refused: RefusedFile,
    retry_at: Tick,
    report_at: Tick,
}

/// A table whose files are refused together.
struct Apart {
    until: Tick,
    report_at: Tick,
    /// What the last refusal named.
    files: Vec<(ObjectName, RefusedFile)>,
}

#[derive(Default)]
struct Standings {
    files: BTreeMap<(Uuid, ObjectName), Standing>,
    /// The tables with a refused whole rewrite that no refused trial explains yet, each with when that is forgotten.
    unexplained: BTreeMap<(Uuid, TableRef), Tick>,
    apart: BTreeMap<(Uuid, TableRef), Apart>,
}

/// Active: the refusals that stand, by database.
#[derive(Default)]
pub(super) struct Refusals(Mutex<Standings>);

/// What one planning pass takes from the refusals of its database.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Review {
    pub held: HeldFiles,
    /// The refusals to report again.
    pub reports: Vec<RefusedFile>,
}

impl Refusals {
    fn standings(&self) -> std::sync::MutexGuard<'_, Standings> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Remembers the files one job of one table of `database` was refused for, and gives those to report. A whole rewrite
    /// that took a file already refused is that file's trial: its other inputs are not held for it.
    pub(super) fn note(&self, database: Uuid, mut files: Vec<(ObjectName, RefusedFile)>, now: Tick) -> Vec<RefusedFile> {
        let Some((_, first)) = files.first() else { return Vec::new() };
        let table = (database, first.table.clone());
        let mut standings = self.standings();
        let Standings { files: held, unexplained, apart } = &mut *standings;
        let mut whole = files.len() > 1 && files.iter().any(|(_, refused)| refused.file.read.is_none());
        if whole && files.iter().any(|(name, _)| held.contains_key(&(database, *name))) {
            files.retain(|(name, _)| held.contains_key(&(database, *name)));
            whole = false;
        }
        let later = now.saturating_add(RETRY);
        let report_at = now.saturating_add(REPEAT);
        let before = unexplained.remove(&table);
        if whole && before.is_some_and(|until| now < until) {
            let reports = files.iter().map(|(_, refused)| refused.clone()).collect();
            apart.insert(table, Apart { until: later, report_at, files });
            return reports;
        }
        if whole { unexplained.insert(table, later); }
        let retry_at = if whole { now } else { later };
        files.into_iter().map(|(name, refused)| {
            held.insert((database, name), Standing { refused: refused.clone(), retry_at, report_at });
            refused
        }).collect()
    }

    /// The tables of `database` with a refused file, and those apart.
    pub(super) fn tables(&self, database: Uuid) -> BTreeSet<TableRef> {
        let standings = self.standings();
        standings.files.iter().filter(|((owner, _), _)| *owner == database).map(|(_, standing)| standing.refused.table.clone())
            .chain(standings.apart.keys().filter(|(owner, _)| *owner == database).map(|(_, table)| table.clone())).collect()
    }

    /// Forgets each refused file of `database` that is not in `live`, the files its catalog holds of
    /// [`Refusals::tables`], and each table whose time apart is over, and gives what a plan at `now` does with the others.
    pub(super) fn review(&self, database: Uuid, live: &BTreeSet<ObjectName>, now: Tick) -> Review {
        let mut review = Review::default();
        let mut standings = self.standings();
        standings.files.retain(|(owner, name), standing| {
            if *owner != database || live.contains(name) { return true; }
            tracing::info!(%database, table = %standing.refused.table, file = %standing.refused.file.file,
                "A file a rewrite could not account for was merged or is gone");
            false
        });
        standings.apart.retain(|(owner, _), apart| *owner != database || now < apart.until);
        for ((_, name), standing) in standings.files.iter_mut().filter(|((owner, _), _)| *owner == database) {
            if standing.report_at <= now {
                standing.report_at = now.saturating_add(REPEAT);
                review.reports.push(standing.refused.clone());
            }
            if standing.retry_at <= now { review.held.due.insert(*name); } else { review.held.withheld.insert(*name); }
        }
        for ((_, table), apart) in standings.apart.iter_mut().filter(|((owner, _), _)| *owner == database) {
            review.held.apart.insert(table.clone());
            if apart.report_at <= now {
                apart.report_at = now.saturating_add(REPEAT);
                review.reports.extend(apart.files.iter().filter(|(name, _)| live.contains(name)).map(|(_, refused)| refused.clone()));
            }
        }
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

    fn names(sequences: impl IntoIterator<Item = u64>) -> BTreeSet<ObjectName> { sequences.into_iter().map(name).collect() }

    fn refused(sequence: u64, level: u8, read: Option<u64>) -> (ObjectName, RefusedFile) {
        (name(sequence), RefusedFile {
            database: DATABASE, table: TableRef::new("public", "docs"),
            file: UnaccountedFile { file: sequence.to_string(), trie: format!("l{level:02}-rc-b07"), recorded: Some(5), read },
        })
    }

    fn table() -> TableRef { TableRef::new("public", "docs") }

    fn held(withheld: impl IntoIterator<Item = u64>, due: impl IntoIterator<Item = u64>) -> HeldFiles {
        HeldFiles { withheld: names(withheld), due: names(due), apart: BTreeSet::new() }
    }

    fn whole(files: impl IntoIterator<Item = u64>) -> Vec<(ObjectName, RefusedFile)> {
        files.into_iter().map(|file| refused(file, 0, None)).collect()
    }

    #[test]
    fn a_refused_file_is_withheld_reported_again_and_tried_again_until_the_catalog_no_longer_holds_it() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let live = names([1, 2]);
        let file = refused(1, 0, Some(4));
        assert_eq!(refusals.note(DATABASE, vec![file.clone()], start), [file.1.clone()]);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]));

        assert_eq!(refusals.review(DATABASE, &live, start), Review { held: held([1], []), reports: Vec::new() });
        let later = start.saturating_add(REPEAT);
        assert_eq!(refusals.review(DATABASE, &live, later), Review { held: held([1], []), reports: vec![file.1.clone()] });
        assert!(refusals.review(DATABASE, &live, later).reports.is_empty(), "one report in each interval");

        let retry = start.saturating_add(RETRY);
        assert_eq!(refusals.review(DATABASE, &live, retry).held, held([], [1]));
        assert_eq!(refusals.review(DATABASE, &live, retry).held, held([], [1]), "a plan alone does not spend the trial");
        refusals.note(DATABASE, vec![file], retry);
        assert_eq!(refusals.review(DATABASE, &live, retry).held, held([1], []), "a refusal does");

        assert_eq!(refusals.review(Uuid::from_u128(2), &BTreeSet::new(), retry), Review::default());
        assert!(!refusals.tables(DATABASE).is_empty(), "another database's plan forgets nothing");
        assert_eq!(refusals.review(DATABASE, &names([2]), retry), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
    }

    #[test]
    fn the_files_of_a_refused_whole_rewrite_are_tried_apart_and_only_the_bad_one_stays() {
        let refusals = Refusals::default();
        let mut now = rtdb_effects::system::monotonic().now();
        let mut next = || { now = now.saturating_add(Duration::from_secs(1)); now };
        // File 2 is bad. The rewrite of the first three names them all.
        refusals.note(DATABASE, whole(1..=3), next());
        assert_eq!(refusals.review(DATABASE, &names(1..=3), next()).held, held([], 1..=3));
        // Files 1 and 3 passed. The trial of file 2 is refused.
        refusals.note(DATABASE, whole([2]), next());
        assert_eq!(refusals.review(DATABASE, &names([2, 4]), next()).held, held([2], []));
        // That explains the first refusal, so one of other files starts over.
        refusals.note(DATABASE, whole([4, 5]), next());
        assert_eq!(refusals.review(DATABASE, &names([2, 4, 5]), next()).held, held([2], [4, 5]));
    }

    #[test]
    fn files_that_pass_alone_and_are_refused_together_leave_their_table_apart_for_an_hour() {
        let refusals = Refusals::default();
        let mut now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, whole([1, 2]), now);
        // Each was rewritten alone, as files 3 and 4, and those are refused together again.
        assert_eq!(refusals.review(DATABASE, &names([3, 4]), now), Review::default());
        assert_eq!(refusals.note(DATABASE, whole([3, 4]), now).len(), 2);
        let apart = HeldFiles { apart: BTreeSet::from([table()]), ..HeldFiles::default() };
        assert_eq!(refusals.review(DATABASE, &names([3, 4]), now), Review { held: apart.clone(), reports: Vec::new() });
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]), "an idle database is planned again when the hour ends");
        // File 3 was rewritten since, so only file 4 is reported again.
        assert_eq!(refusals.review(DATABASE, &names([4]), now.saturating_add(REPEAT)), Review { held: apart, reports: vec![refused(4, 0, None).1] });

        now = now.saturating_add(RETRY);
        assert_eq!(refusals.review(DATABASE, &names([4, 5]), now), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
        refusals.note(DATABASE, whole([4, 5]), now);
        assert_eq!(refusals.review(DATABASE, &names([4, 5]), now).held, held([], [4, 5]), "one of them can be bad by now");
    }

    #[test]
    fn a_whole_refusal_long_after_another_does_not_leave_the_table_apart() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, whole([1, 2]), now);
        let later = now.saturating_add(RETRY);
        refusals.note(DATABASE, whole([3, 4]), later);
        assert_eq!(refusals.review(DATABASE, &names([3, 4]), later).held, held([], [3, 4]));
    }

    #[test]
    fn a_slot_refused_on_trial_waits_and_is_tried_again_whole() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let slot = || (1..=5).map(|file| refused(file, 1, None)).collect::<Vec<_>>();
        refusals.note(DATABASE, slot(), now);
        assert_eq!(refusals.review(DATABASE, &names(1..=6), now).held, held([], 1..=5));
        // The trial took the slot, with a file that was not refused before.
        let mut trial = slot();
        trial.push(refused(6, 1, None));
        assert_eq!(refusals.note(DATABASE, trial, now).len(), 5);
        assert_eq!(refusals.review(DATABASE, &names(1..=6), now).held, held(1..=5, []));
        assert_eq!(refusals.review(DATABASE, &names(1..=6), now.saturating_add(RETRY)).held, held([], 1..=5));
    }
}
