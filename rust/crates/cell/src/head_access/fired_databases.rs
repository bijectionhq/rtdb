//! The databases of a pool that hold a fired, unclaimed row deadline, one due of each.
//!
//! A reader that knows the databases it serves finds here which of them owe work, whatever table or purpose the deadline
//! has and however long the database has been idle. The walk rests on the order of the fired index's writes
//! ([`rtdb_cell_due::fired_dues`]): the entry stands before a fire can be claimed, and goes only after it ended.

#[path = "fired_databases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fired_databases_step;

use std::collections::BTreeSet;

use rtdb_cell_due::{fired_dues::{FiredDatabasePosition, LIST_PAGE, after_error}, listing_step::{AfterRefusal, SILENT_DATABASES, page_ends}};
use rtdb_row_deadlines::TimerId;

use super::{*, judge_step::{AtDatabase, at_database}, row_deadlines::{JudgedFired, unread_fired}};
use fired_databases_step::{entries_wanted, first_untold, page_keeps, resumes_at, stands_within, walk_ends};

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
        let mut dues = Vec::new();
        let mut unjudged = BTreeSet::new();
        let (mut unnamed, mut examined, mut silent) = (0, 0, SILENT_DATABASES);
        // `scan` walks the index. `after` is the last database the caller may see, the only one a token names.
        let (mut scan, mut within) = resume.map_or((None, None), walk_start);
        let mut after = resume.copied();
        loop {
            let databases = match within.take() {
                Some((db, timer)) => vec![(Some(db), Some(timer))],
                None => {
                    let listed = self.registers.fired_dues().databases(&pool, scan.as_deref(), LIST_PAGE).await?;
                    scan = listed.through;
                    listed.names.into_iter().map(|db| (db, None)).collect()
                }
            };
            for (db, from) in databases {
                let Some(db) = db else {
                    unnamed += 1;
                    continue;
                };
                let mut strayed = false;
                let first = self.first_fired(&pool, db, from, (&mut examined, &mut silent, &mut strayed), &mut admits).await?;
                if strayed && !matches!(first, FirstFired::Refused) && admits.admits_database(db).await? { unjudged.insert(db); }
                match first {
                    FirstFired::Refused => continue,
                    FirstFired::Stopped(timer) => {
                        return Ok(FiredDatabasePage { dues, unjudged, unnamed, resume: Some(FiredDatabasePosition::Within(db, timer)) });
                    }
                    FirstFired::Pending(due) => dues.push(due),
                    FirstFired::Unjudged => { unjudged.insert(db); }
                    FirstFired::Nothing => {}
                }
                after = Some(FiredDatabasePosition::Past(db));
                if page_ends(dues.len(), limit, examined, FIRED_DEADLINE_SCAN, silent) {
                    return Ok(FiredDatabasePage { dues, unjudged, unnamed, resume: after });
                }
            }
            if walk_ends(scan.is_some()) { return Ok(FiredDatabasePage { dues, unjudged, unnamed, resume: None }); }
        }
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
                let due = match fired.entry(pool, db, timer).await {
                    Err(error) if matches!(after_error(&error, 0, 0), AfterRefusal::Names { .. }) => {
                        if !admits.admits_database(db).await? { return Ok(FirstFired::Refused); }
                        *examined += 1;
                        unread_fired(db, &error);
                        return Ok(FirstFired::Unjudged);
                    }
                    due => due?,
                };
                let Some(due) = due else { continue };
                if !admits.admits(&due).await? { return Ok(FirstFired::Refused); }
                *examined += 1;
                match self.judged_fired(pool, due, silent).await? {
                    JudgedFired::Listed(due) => return Ok(FirstFired::Pending(due)),
                    JudgedFired::Unjudged => return Ok(FirstFired::Unjudged),
                    JudgedFired::Nothing => {}
                }
                if *examined >= FIRED_DEADLINE_SCAN { return Ok(FirstFired::Stopped(timer)); }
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
    use rtdb_row_deadlines::NamedSlot;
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
        let slot = NamedSlot { row: due.row.row.clone(), role: due.row.role.clone(), slot: Slot::FiredPending(due.row.slot) };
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
