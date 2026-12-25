//! The databases that pages of deadlines name as not judged, so that an operator hears of one that stays.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::effects::Tick;
use parking_lot::Mutex;
use rtdb_cell::head_access::Db;

use super::lasting_step::{Named, is_over, named_again};

/// How many databases are followed at once.
const FOLLOWED: usize = 1024;

/// It holds only what the pages of this node named. A database that no reader asks for is not followed.
#[derive(Default)]
pub(super) struct UnjudgedDatabases(Mutex<Followed>);

#[derive(Default)]
struct Followed {
    /// The moment from which the seconds count.
    began: Option<Tick>,
    named: BTreeMap<Db, Named>,
}

impl UnjudgedDatabases {
    /// Follows what a page said at `now`: it named `unjudged` and listed a deadline of each of `listed`. An incident ends when a
    /// page judges the database again, or when no page has named it for ten minutes.
    pub(super) fn page(&self, unjudged: &BTreeSet<Db>, listed: impl Iterator<Item = Db>, now: Tick) {
        let (mut lasting, mut over) = (Vec::new(), Vec::new());
        {
            let mut followed = self.0.lock();
            let began = *followed.began.get_or_insert(now);
            let now = now.saturating_duration_since(began).as_secs();
            for db in listed.filter(|db| !unjudged.contains(db)) {
                if followed.named.remove(&db).is_some_and(|named| named.told) { over.push(db); }
            }
            followed.named.retain(|db, named| {
                let ends = is_over(*named, now);
                if ends && named.told { over.push(*db); }
                !ends
            });
            for db in unjudged {
                let before = followed.named.get(db).copied();
                if before.is_none() && followed.named.len() >= FOLLOWED { continue; }
                let (named, told) = named_again(before, now);
                followed.named.insert(*db, named);
                if told { lasting.push(*db); }
            }
        }
        // Below the level of an incident, this is a note that one ended.
        for db in over { tracing::info!(target: "rtdb::incident", database = %db, "The row deadlines of a database are no longer named as not judged"); }
        for db in lasting {
            tracing::error!(target: "rtdb::incident", database = %db,
                "The row deadlines of a database could not be judged for ten minutes. One that is due may wait there");
        }
    }
}
