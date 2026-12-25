//! The databases that pages of deadlines name as not judged, so that an operator hears of one that stays.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::effects::Tick;
use parking_lot::Mutex;
use rtdb_cell::head_access::Db;

use super::lasting_step::{APART_SECONDS, Named, named_again};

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
    /// Follows what a page said at `now`: it named `unjudged` and listed a deadline of each of `listed`.
    pub(super) fn page(&self, unjudged: &BTreeSet<Db>, listed: impl Iterator<Item = Db>, now: Tick) {
        let mut lasting = Vec::new();
        {
            let mut followed = self.0.lock();
            let began = *followed.began.get_or_insert(now);
            let now = now.saturating_duration_since(began).as_secs();
            for db in listed.filter(|db| !unjudged.contains(db)) { followed.named.remove(&db); }
            if followed.named.len() + unjudged.len() > FOLLOWED {
                followed.named.retain(|_, named| now.saturating_sub(named.last) <= APART_SECONDS);
            }
            for db in unjudged {
                let before = followed.named.get(db).copied();
                if before.is_none() && followed.named.len() >= FOLLOWED { continue; }
                let (named, told) = named_again(before, now);
                followed.named.insert(*db, named);
                if told { lasting.push(*db); }
            }
        }
        for db in lasting {
            tracing::error!(target: "rtdb::incident", database = %db,
                "The row deadlines of a database could not be judged for ten minutes. One that is due may wait there");
        }
    }
}
