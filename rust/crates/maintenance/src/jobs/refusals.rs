//! The files a rewrite could not account for, as the process that plans their database remembers them.
//!
//! A merge of the same file gives the same refusal, at the full cost of the merge, and while it is in the table's
//! roll-up nothing else rolls up. So the planner leaves the file out of every job, and the rest of the table goes on.
//! The file stays live and is read as before. The refusal is reported again after [`REPEAT`] for as long as the catalog
//! holds the file, and no longer.
//!
//! A refusal that gives the rows read of a file is of that file. One that gives none is of a whole rewrite, whose good
//! files it names too. So refused files are tried apart: a file above level 0 in a rewrite of its own, and one level-0
//! file at a time in the roll-up, which needs the others. After a refusal of one file its next trial waits [`RETRY`],
//! which finds a worker whose code changed. After a refusal of a whole rewrite the trials start at once, and each good
//! file then leaves with its own. Only a refusal spends a trial: one that was planned and not built stays due. A new
//! process has no memory and tries every file at once.

use std::{collections::{BTreeMap, BTreeSet}, sync::Mutex, time::Duration};

use logkeeper_contract::effects::Tick;
use rtdb_value::{id::TableRef, object::ObjectName};
use uuid::Uuid;

use crate::{failure::RefusedFile, job::HeldFiles};

/// How long a file refused by itself is left out of merges before it is tried again.
pub(super) const RETRY: Duration = Duration::from_secs(3600);
/// The most files above level 0 of one table that a plan tries, each in a rewrite of its own.
pub(super) const TRIALS_PER_PLAN: usize = 4;
/// The least time between two reports of one refused file.
pub(super) const REPEAT: Duration = Duration::from_secs(60);

struct Standing {
    refused: RefusedFile,
    retry_at: Tick,
    report_at: Tick,
    /// When a plan last tried the file, so that one no job takes passes its turn on.
    planned_at: Option<Tick>,
}

/// Active: the refusals that stand, by database and file.
#[derive(Default)]
pub(super) struct Refusals(Mutex<BTreeMap<(Uuid, ObjectName), Standing>>);

/// What one planning pass takes from the refusals of its database.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Review {
    pub held: HeldFiles,
    /// The refusals to report again.
    pub due: Vec<RefusedFile>,
}

impl Refusals {
    fn held(&self) -> std::sync::MutexGuard<'_, BTreeMap<(Uuid, ObjectName), Standing>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Remembers the files one job of `database` was refused for, and gives those to report. A whole rewrite that
    /// took a file on trial is refused for that file: its other inputs are not held yet, and the next plan takes them
    /// without it.
    pub(super) fn note(&self, database: Uuid, mut files: Vec<(ObjectName, RefusedFile)>, now: Tick) -> Vec<RefusedFile> {
        let mut held = self.held();
        let mut suspected = files.len() > 1 && files.iter().any(|(_, refused)| refused.file.read.is_none());
        if suspected && files.iter().any(|(name, _)| held.contains_key(&(database, *name))) {
            files.retain(|(name, _)| held.contains_key(&(database, *name)));
            suspected = false;
        }
        let retry_at = if suspected { now } else { now.saturating_add(RETRY) };
        for (name, refused) in &files {
            held.insert((database, *name), Standing {
                refused: refused.clone(), retry_at, report_at: now.saturating_add(REPEAT), planned_at: None,
            });
        }
        files.into_iter().map(|(_, refused)| refused).collect()
    }

    /// The tables of `database` with a refused file.
    pub(super) fn tables(&self, database: Uuid) -> BTreeSet<TableRef> {
        self.held().iter().filter(|((owner, _), _)| *owner == database).map(|(_, standing)| standing.refused.table.clone()).collect()
    }

    /// Forgets each refused file of `database` that is not in `live`, the files its catalog holds of
    /// [`Refusals::tables`], and gives what a plan at `now` does with the others.
    pub(super) fn review(&self, database: Uuid, live: &BTreeSet<ObjectName>, now: Tick) -> Review {
        let mut review = Review::default();
        let mut held = self.held();
        held.retain(|(owner, name), standing| {
            if *owner != database || live.contains(name) { return true; }
            tracing::info!(%database, table = %standing.refused.table, file = %standing.refused.file.file,
                "A file a rewrite could not account for was merged or is gone");
            false
        });
        let mut standing: Vec<_> = held.iter_mut().filter(|((owner, _), _)| *owner == database)
            .map(|((_, name), standing)| (*name, standing)).collect();
        // The file that waited longest since a plan last tried it goes first.
        standing.sort_by_key(|(name, standing)| (standing.planned_at, *name));
        let mut trials: BTreeMap<(TableRef, bool), usize> = BTreeMap::new();
        for (name, standing) in standing {
            if standing.report_at <= now {
                standing.report_at = now.saturating_add(REPEAT);
                review.due.push(standing.refused.clone());
            }
            let level_zero = standing.refused.file.level_zero();
            let most = if level_zero { 1 } else { TRIALS_PER_PLAN };
            let planned = trials.entry((standing.refused.table.clone(), level_zero)).or_default();
            if standing.retry_at <= now && *planned < most {
                *planned += 1;
                standing.planned_at = Some(now);
                review.held.tried.insert(name);
            } else {
                review.held.withheld.insert(name);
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

    fn held(withheld: impl IntoIterator<Item = u64>, tried: impl IntoIterator<Item = u64>) -> HeldFiles {
        HeldFiles { withheld: names(withheld), tried: names(tried) }
    }

    #[test]
    fn a_refused_file_is_withheld_reported_again_and_tried_again_until_the_catalog_no_longer_holds_it() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let live = names([1, 2]);
        let file = refused(1, 0, Some(4));
        assert_eq!(refusals.note(DATABASE, vec![file.clone()], start), [file.1.clone()]);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([TableRef::new("public", "docs")]));

        assert_eq!(refusals.review(DATABASE, &live, start), Review { held: held([1], []), due: Vec::new() });
        let later = start.saturating_add(REPEAT);
        assert_eq!(refusals.review(DATABASE, &live, later), Review { held: held([1], []), due: vec![file.1.clone()] });
        assert!(refusals.review(DATABASE, &live, later).due.is_empty(), "one report in each interval");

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
        refusals.note(DATABASE, (1..=3).map(|file| refused(file, 0, None)).collect(), next());
        assert_eq!(refusals.review(DATABASE, &names(1..=3), next()).held, held([2, 3], [1]));
        // File 1 was merged. A flush added file 4, which the trial of file 2 takes too.
        assert_eq!(refusals.review(DATABASE, &names(2..=4), next()).held, held([3], [2]));
        let reported = refusals.note(DATABASE, vec![refused(2, 0, None), refused(4, 0, None)], next());
        assert_eq!(reported, [refused(2, 0, None).1], "only the file on trial is held for it");
        assert_eq!(refusals.review(DATABASE, &names(2..=4), next()).held, held([2], [3]));
        assert_eq!(refusals.review(DATABASE, &names([2]), next()).held, held([2], []));
    }

    #[test]
    fn files_above_level_zero_are_tried_a_few_in_each_plan_and_in_turn() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, (1..=6).map(|file| refused(file, 2, None)).collect(), start);
        assert_eq!(refusals.review(DATABASE, &names(1..=6), start).held, held([5, 6], 1..=4));
        assert_eq!(refusals.review(DATABASE, &names(1..=6), start.saturating_add(Duration::from_secs(1))).held, held([3, 4], [5, 6, 1, 2]));
    }
}
