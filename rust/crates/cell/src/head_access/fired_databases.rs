//! The databases of a pool that hold a fired, unclaimed row deadline, one due of each.
//!
//! A reader that knows the databases it serves finds here which of them owe work, whatever table or purpose the deadline
//! has and however long the database has been idle. The walk rests on the order of the fired index's writes
//! ([`rtdb_cell_due::fired_dues`]): the entry stands before a fire can be claimed, and goes only after it ended.

#[path = "fired_databases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fired_databases_step;
#[path = "fired_databases_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fired_databases_w34_step;

use std::collections::BTreeSet;

use rtdb_cell_due::{fired_dues::{FiredDatabasePosition, LIST_PAGE, after_error}, listing_step::{AfterRefusal, SILENT_DATABASES, page_ends}};
use rtdb_attachment::timer::TimerId;

use super::{*, judge_step::{AtDatabase, at_database}, row_deadlines::{JudgedFired, unread_fired}};
use fired_databases_step::{entries_wanted, first_untold, page_keeps, resumes_at, stands_within, walk_ends};
use fired_databases_w34_step::{passed_names, resume_after};

/// One page of databases with a fired, unclaimed deadline, by database id, each with its first such deadline by timer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDatabasePage {
    pub dues: Vec<FiredRowDue>,
    /// The databases that the page passed because their deadlines cannot be judged now. The caller asks for them again.
    pub unjudged: BTreeSet<Db>,
    /// How many names the page passed that are no database's. A fired deadline may stand behind each.
    pub unnamed: u64,
    pub resume: Option<FiredDatabasePosition>,
}

/// What the walk found of one database.
enum FirstFired {
    /// The caller may not read the database.
    Refused,
    Pending(FiredRowDue),
    /// It may hold a deadline that cannot be told now.
    Unjudged,
    /// No entry of it is fired and pending at its head.
    Nothing,
    /// The page has examined its share, and the entries after this timer are left.
    Stopped(TimerId),
}

/// The last name that the walk of the index passed, and the entry of that database behind which it goes on.
fn walk_start(resume: &FiredDatabasePosition) -> (Option<String>, Option<(Db, TimerId)>) {
    let (db, timer) = match resume {
        FiredDatabasePosition::Past(db) => (*db, None),
        FiredDatabasePosition::Within(db, timer) => (*db, Some(*timer)),
    };
    (Some(db.to_string()), stands_within(db, timer))
}

/// What a page has of its walk so far.
struct Walk {
    dues: Vec<FiredRowDue>,
    unjudged: BTreeSet<Db>,
    examined: usize,
    /// How many databases in a row may still give no answer.
    silent: usize,
    limit: usize,
}

impl Walk {
    /// Takes what was found of `db` into the page, and answers where the next page goes on if this one ends here.
    fn take(&mut self, db: Db, first: FirstFired) -> Option<FiredDatabasePosition> {
        match first {
            FirstFired::Refused => return None,
            FirstFired::Stopped(timer) => return Some(FiredDatabasePosition::Within(db, timer)),
            FirstFired::Pending(due) => self.dues.push(due),
            FirstFired::Unjudged => { self.unjudged.insert(db); }
            FirstFired::Nothing => {}
        }
        let ends = page_ends(self.dues.len(), self.limit, self.examined, FIRED_DEADLINE_SCAN, self.silent);
        resume_after(ends, FiredDatabasePosition::Past(db))
    }
}

impl HeadAccess {
    /// One page of the databases of `pool` that hold a fired, unclaimed deadline, at most `limit` and at most
    /// [`FIRED_DEADLINE_SCAN`] examined entries. A database leaves the walk at its first pending deadline, so one with a
    /// large backlog takes one place and keeps none after it waiting.
    ///
    /// `admits` is the caller's authority, applied as [`Self::fired_row_deadlines`] applies it. A refused database is
    /// passed before it is counted, verified or named by a position.
    ///
    /// A database that cannot be judged now is passed too, and the page names it: one that moves or has no head yet, and one
    /// whose entry, head or slots cannot be read, which must not end every walk of the pool. A name that is no database's is
    /// passed and counted. The page stops behind [`SILENT_DATABASES`] in a row that give no answer. An unavailable store of the
    /// index refuses it.
    pub async fn fired_databases(
        &self, pool: &str, resume: Option<&FiredDatabasePosition>, limit: usize, mut admits: impl FiredDueGate,
    ) -> Result<FiredDatabasePage> {
        let pool = Pool::new(pool);
        let mut walk = Walk { dues: Vec::new(), unjudged: BTreeSet::new(), examined: 0, silent: SILENT_DATABASES, limit };
        let mut unnamed = 0;
        // `scan` walks the index. A token names only a database that the caller may see.
        let (mut scan, mut within) = resume.map_or((None, None), walk_start);
        let resume = loop {
            let databases = self.next_databases(&pool, within.take(), &mut scan).await?;
            let (passed, stop) = self.walk_listed(&pool, databases, &mut walk, &mut admits).await?;
            unnamed = passed_names(unnamed, passed);
            if stop.is_some() { break stop; }
            if walk_ends(scan.is_some()) { break None; }
        };
        Ok(FiredDatabasePage { dues: walk.dues, unjudged: walk.unjudged, unnamed, resume })
    }

    /// The databases that the walk judges next: the one that its position stands in, or the next listing behind `scan`.
    async fn next_databases(
        &self, pool: &Pool, within: Option<(Db, TimerId)>, scan: &mut Option<String>,
    ) -> Result<Vec<(Option<Db>, Option<TimerId>)>> {
        if let Some((db, timer)) = within { return Ok(vec![(Some(db), Some(timer))]); }
        let listed = self.registers.fired_dues().databases(pool, scan.as_deref(), LIST_PAGE).await?;
        *scan = listed.through;
        Ok(listed.names.into_iter().map(|db| (db, None)).collect())
    }

    /// Judges `databases` in order. It answers how many names were no database's, and where the next page goes on if this one
    /// ends among them.
    async fn walk_listed(
        &self, pool: &Pool, databases: Vec<(Option<Db>, Option<TimerId>)>, walk: &mut Walk, admits: &mut impl FiredDueGate,
    ) -> Result<(u64, Option<FiredDatabasePosition>)> {
        let mut unnamed = 0;
        let stop = 'listed: {
            for (db, from) in databases {
                let Some(db) = db else {
                    unnamed += 1;
                    continue;
                };
                let mut strayed = false;
                let first = self.first_fired(pool, db, from, (&mut walk.examined, &mut walk.silent, &mut strayed), admits).await?;
                let unjudged = &mut walk.unjudged;
                if strayed && !matches!(first, FirstFired::Refused) && admits.admits_database(db).await? { unjudged.insert(db); }
                let stop = walk.take(db, first);
                if stop.is_some() { break 'listed stop; }
            }
            None
        };
        Ok((unnamed, stop))
    }

    /// What the entry of `timer` says of `db`: `Nothing` where it is gone, or its head does not hold it fired and pending.
    async fn examined_entry(
        &self, pool: &Pool, db: Db, timer: TimerId, (examined, silent): (&mut usize, &mut usize), admits: &mut impl FiredDueGate,
    ) -> Result<FirstFired> {
        let due = match self.registers.fired_dues().entry(pool, db, timer).await {
            Err(error) if matches!(after_error(&error, 0, 0), AfterRefusal::Names { .. }) => {
                if !admits.admits_database(db).await? { return Ok(FirstFired::Refused); }
                *examined += 1;
                unread_fired(db, &error);
                return Ok(FirstFired::Unjudged);
            }
            due => due?,
        };
        let first = match due {
            Some(due) => self.admitted_entry(pool, due, (examined, silent), admits).await?,
            None => FirstFired::Nothing,
        };
        if let FirstFired::Nothing = first
            && let Some(stop) = fired_databases_step::stopped_at(*examined, FIRED_DEADLINE_SCAN, timer)
        {
            return Ok(FirstFired::Stopped(stop));
        }
        Ok(first)
    }

    async fn admitted_entry(
        &self, pool: &Pool, due: FiredDue, (examined, silent): (&mut usize, &mut usize), admits: &mut impl FiredDueGate,
    ) -> Result<FirstFired> {
        if !admits.admits(&due).await? { return Ok(FirstFired::Refused); }
        *examined += 1;
        match self.judged_fired(pool, due, silent).await? {
            JudgedFired::Listed(due) => return Ok(FirstFired::Pending(due)),
            JudgedFired::Unjudged => return Ok(FirstFired::Unjudged),
            JudgedFired::Nothing => {}
        }
        Ok(FirstFired::Nothing)
    }

    /// `db`'s first entry after `after` that its head holds fired and pending. It sets `strayed` where it passed a key of the
    /// database that names no timer, so that the caller names the database whatever was found besides.
    async fn first_fired(
        &self, pool: &Pool, db: Db, after: Option<TimerId>, (examined, silent, strayed): (&mut usize, &mut usize, &mut bool),
        admits: &mut impl FiredDueGate,
    ) -> Result<FirstFired> {
        let fired = self.registers.fired_dues();
        let mut scan = after.map(|timer| timer.to_string());
        loop {
            let want = entries_wanted(FIRED_DEADLINE_SCAN, *examined, LIST_PAGE);
            let page = fired.ids(pool, db, scan.as_deref(), want).await?;
            for timer in page.names {
                let Some(timer) = timer else {
                    *strayed = true;
                    continue;
                };
                // An entry that is gone was not examined. The share is never used up here, so it ends nothing either.
                match self.examined_entry(pool, db, timer, (&mut *examined, &mut *silent), admits).await? {
                    FirstFired::Nothing => {}
                    first => return Ok(first),
                }
            }
            scan = page.through;
            if scan.is_none() { return Ok(FirstFired::Nothing); }
        }
    }
}

impl StandingDeadlines<FiredRowDue> {
    /// The page up to the first database whose listed due was withheld although the database may hold another, and where
    /// the walk goes on. `listed` is what was judged, in page order.
    ///
    /// A fork's slot can name a row that an ancestor erased, and then the next timer of that fork is read. A fork past the
    /// page's bound is read by the next page, which opens at least one, so no limit is too large. A database that could
    /// not be judged now ends nothing: the page names it.
    pub fn through_first_withheld(mut self, listed: &[(Db, TimerId)]) -> (Self, Option<FiredDatabasePosition>) {
        let places = self.places(listed);
        let told: Vec<_> = places.iter().map(|place| matches!(place, AtDatabase::Told)).collect();
        let withheld = first_untold(&told).and_then(|at| Some((listed.get(at)?, places.get(at)?)));
        let Some((&(db, timer), place)) = withheld else { return (self, None) };
        let from_first = matches!(place, AtDatabase::FromFirst);
        self.deadlines.retain(|(due, _, _)| page_keeps(due.db.0.as_u128(), db.0.as_u128()));
        self.beyond.clear();
        (self, Some(resumes_at(from_first, FiredDatabasePosition::at(db), FiredDatabasePosition::Within(db, timer))))
    }

    /// What the page does at each listed database.
    fn places(&self, listed: &[(Db, TimerId)]) -> Vec<AtDatabase> {
        let standing: BTreeSet<_> = self.deadlines.iter().map(|(due, _, _)| due.db).collect();
        listed.iter()
            .map(|(db, _)| at_database(standing.contains(db), self.unjudged.contains(db), self.beyond.contains(db)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::row_deadline::{Armed, FiredPending, FiredRow, RowAddress, Slot};
    use rtdb_row_deadline_store::NamedSlot;
    use rtdb_value::id::TableRef;

    fn due(db: u128) -> FiredRowDue {
        FiredRowDue {
            db: Db(Uuid::from_u128(db)), id: TimerId::of_test(db + 100), writer_epoch: rtdb_value::coord::WriterEpoch(1), owner: 0,
            row: FiredRow {
                row: RowAddress { table: TableRef::new("app", "ranges"), row_key: b"a".to_vec() }, role: "owner".into(),
                slot: FiredPending { armed: Armed { at_micros: 1, event_id: Uuid::from_u128(db + 100) }, fired_at_micros: 2 },
            },
        }
    }

    fn cleared(db: u128) -> (FiredRowDue, NamedSlot, [u8; 16]) {
        let due = due(db);
        let slot = NamedSlot {
            row: due.row.row.clone(), role: due.row.role.clone(), slot: Slot::FiredPending(due.row.slot), interest: false,
        };
        (due, slot, [0; 16])
    }

    fn page(standing: &[u128], unjudged: &[u128], beyond: &[u128]) -> (Vec<u128>, Option<FiredDatabasePosition>) {
        let set = |ids: &[u128]| ids.iter().map(|&id| Db(Uuid::from_u128(id))).collect();
        let listed: Vec<_> = (1..=4).map(due).map(|due| (due.db, due.id)).collect();
        let (kept, resume) = StandingDeadlines {
            deadlines: standing.iter().map(|&db| cleared(db)).collect(), unjudged: set(unjudged), beyond: set(beyond),
        }.through_first_withheld(&listed);
        assert!(kept.beyond.is_empty());
        (kept.deadlines.into_iter().map(|(due, _, _)| due.db.0.as_u128()).collect(), resume)
    }

    #[test]
    fn a_withheld_due_ends_the_page_where_the_walk_goes_on() {
        let db = |id| Db(Uuid::from_u128(id));
        assert_eq!(page(&[1, 2, 3, 4], &[], &[]), (vec![1, 2, 3, 4], None));
        assert_eq!(page(&[1, 3, 4], &[2], &[]), (vec![1, 3, 4], None), "a database that cannot be judged now is named and ends nothing");
        assert_eq!(page(&[1, 3, 4], &[], &[]), (vec![1], Some(FiredDatabasePosition::Within(db(2), TimerId::of_test(102)))),
            "another due of the database is read next");
        assert_eq!(page(&[1, 4], &[2], &[3]), (vec![1], Some(FiredDatabasePosition::at(db(3)))),
            "a fork past the bound is read from its first entry");
    }
}
