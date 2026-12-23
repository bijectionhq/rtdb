//! The databases of a pool that hold a fired, unclaimed row deadline, one due of each.
//!
//! A reader that knows the databases it serves finds here which of them owe work, whatever table or purpose the deadline
//! has and however long the database has been idle. The walk rests on the order of the fired index's writes
//! ([`rtdb_cell_due::fired_dues`]): the entry stands before a fire can be claimed, and goes only after it ended.

use rtdb_cell_due::fired_dues::{FiredDatabasePosition, LIST_PAGE};
use rtdb_row_deadlines::TimerId;
use rtdb_value::error::Kind;

use super::*;

/// One page of databases with a fired, unclaimed deadline, by database id, each with its first such deadline by timer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDatabasePage {
    pub dues: Vec<FiredRowDue>,
    pub resume: Option<FiredDatabasePosition>,
}

/// What the walk found of one database.
enum FirstFired {
    /// The caller may not read the database.
    Refused,
    Pending(FiredRowDue),
    /// No entry of it is fired and pending at its head.
    Nothing,
    /// The page has examined its share, and the entries after this timer are left.
    Stopped(TimerId),
}

impl HeadAccess {
    /// One page of the databases of `pool` that hold a fired, unclaimed deadline, at most `limit` and at most
    /// [`FIRED_DEADLINE_SCAN`] examined entries. A database leaves the walk at its first pending deadline, so one with a
    /// large backlog takes one place and keeps none after it waiting.
    ///
    /// `admits` is the caller's authority, applied as [`Self::fired_row_deadlines`] applies it. A refused database is
    /// passed before it is counted, verified or named by a position.
    ///
    /// A database whose head or slots cannot be decoded is passed too, with a warning. No claim of its deadlines can
    /// succeed, and it must not end every walk of the pool. An unavailable store or keeper refuses the page.
    pub async fn fired_databases(
        &self, pool: &str, resume: Option<&FiredDatabasePosition>, limit: usize, mut admits: impl FiredDueGate,
    ) -> Result<FiredDatabasePage> {
        let pool = Pool::new(pool);
        let mut dues = Vec::new();
        let mut examined = 0;
        // `scan` walks the index. `after` is the last database the caller may see, the only one a token names.
        let (mut scan, mut within) = match resume {
            None => (None, None),
            Some(FiredDatabasePosition::Past(db)) => (Some(*db), None),
            Some(FiredDatabasePosition::Within(db, timer)) => (Some(*db), Some((*db, *timer))),
        };
        let mut after = resume.copied();
        loop {
            let (databases, complete) = match within.take() {
                Some((db, timer)) => (vec![(db, Some(timer))], false),
                None => {
                    let listed = self.registers.fired_dues().databases(&pool, scan, LIST_PAGE).await?;
                    let complete = listed.len() < LIST_PAGE;
                    (listed.into_iter().map(|db| (db, None)).collect(), complete)
                }
            };
            for (db, from) in databases {
                scan = Some(db);
                match self.first_fired(&pool, db, from, &mut examined, &mut admits).await? {
                    FirstFired::Refused => continue,
                    FirstFired::Stopped(timer) => {
                        return Ok(FiredDatabasePage { dues, resume: Some(FiredDatabasePosition::Within(db, timer)) });
                    }
                    FirstFired::Pending(due) => dues.push(due),
                    FirstFired::Nothing => {}
                }
                after = Some(FiredDatabasePosition::Past(db));
                if dues.len() >= limit || examined >= FIRED_DEADLINE_SCAN {
                    return Ok(FiredDatabasePage { dues, resume: after });
                }
            }
            if complete { return Ok(FiredDatabasePage { dues, resume: None }); }
        }
    }

    /// `db`'s first entry after `after` that its head holds fired and pending.
    async fn first_fired(
        &self, pool: &Pool, db: Db, mut after: Option<TimerId>, examined: &mut usize, admits: &mut impl FiredDueGate,
    ) -> Result<FirstFired> {
        let fired = self.registers.fired_dues();
        loop {
            let want = (FIRED_DEADLINE_SCAN - *examined).min(LIST_PAGE);
            let timers = fired.ids(pool, db, after, want).await?;
            let complete = timers.len() < want;
            for timer in timers {
                after = Some(timer);
                let Some(due) = fired.entry(pool, db, timer).await? else { continue };
                if !admits.admits(&due).await? { return Ok(FirstFired::Refused); }
                *examined += 1;
                match self.verified_fired(pool, due).await {
                    Ok(Some(due)) => return Ok(FirstFired::Pending(due)),
                    Ok(None) => {}
                    Err(error) if matches!(error.kind, Kind::Fault(_) | Kind::Unsupported(_)) => {
                        tracing::warn!(database = %db, code = %error.code.name, "The fired deadlines of a database cannot be read");
                        return Ok(FirstFired::Nothing);
                    }
                    Err(error) => return Err(error),
                }
                if *examined >= FIRED_DEADLINE_SCAN { return Ok(FirstFired::Stopped(timer)); }
            }
            if complete { return Ok(FirstFired::Nothing); }
        }
    }
}

impl StandingDeadlines<FiredRowDue> {
    /// The page up to the first database whose listed due was withheld although the database may hold another, and where
    /// the walk goes on. `listed` is what was judged, in page order.
    ///
    /// A fork's slot can name a row that an ancestor erased, and then the next timer of that fork is read. A fork past the
    /// page's bound is read by the next page, which opens at least one, so no limit is too large. A database that could
    /// not be judged now is left out, as from every page.
    pub fn through_first_withheld(mut self, listed: &[(Db, TimerId)]) -> (Self, Option<FiredDatabasePosition>) {
        let standing: std::collections::BTreeSet<_> = self.deadlines.iter().map(|(due, _, _)| due.db).collect();
        let withheld = listed.iter().find(|(db, _)| !standing.contains(db) && !self.unjudged.contains(db));
        let Some(&(db, timer)) = withheld else { return (self, None) };
        let resume = if self.beyond.contains(&db) { FiredDatabasePosition::at(db) } else { FiredDatabasePosition::Within(db, timer) };
        self.deadlines.retain(|(due, _, _)| due.db < db);
        self.beyond.clear();
        (self, Some(resume))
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
        assert_eq!(page(&[1, 3, 4], &[2], &[]), (vec![1, 3, 4], None), "a database that cannot be judged now is left out");
        assert_eq!(page(&[1, 3, 4], &[], &[]), (vec![1], Some(FiredDatabasePosition::Within(db(2), TimerId::of_test(102)))),
            "another due of the database is read next");
        assert_eq!(page(&[1, 4], &[2], &[3]), (vec![1], Some(FiredDatabasePosition::at(db(3)))),
            "a fork past the bound is read from its first entry");
    }
}
