//! The erases a database reads under (IDEAL §4): those in its own erase ledger and in its lineage's, each ancestor's and
//! each lost database id's it succeeds, issued before or after the fork alike.
//!
//! An entity erased at `(t_e, ordinal)` reads as absent at every cut for every version whose `(system time, ordinal)`
//! is at or below it, including a descendant's own later versions up to it; a version written after it, even at `t_e`
//! itself, is new data.
//!
//! A read's masks add, to those erases, the versions a revoked custody group placed: each reads as absent at every
//! cut, and a later version of the same entity written outside the group stays visible.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_types::{Iid, Interval, TableRef, Timestamp};

use rtdb_format::custody_group;
use rtdb_lineage::Ancestor;

/// The subjects of one erase: per table, the `iid`s it erased, each with the event ordinal its erase took at the
/// admission time `t_e`. Every version of a subject ordered at or below `(t_e, ordinal)` is erased.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasedSubjects {
    pub t_e: Timestamp,
    pub tables: BTreeMap<TableRef, BTreeMap<Iid, u64>>,
}

impl ErasedSubjects {
    /// The subjects of `table` with their erases' ordinals, where the erase names any.
    pub fn of(&self, table: &TableRef) -> Option<&BTreeMap<Iid, u64>> {
        self.tables.get(table).filter(|subjects| !subjects.is_empty())
    }
}

/// Re-reads, once and bypassing any lease, the masking a read's ancestors may have advanced since its lineage erasures
/// were read, for a read that met a key its erasures do not explain.
#[async_trait::async_trait]
pub trait Remask: Send + Sync {
    /// `current` extended with every erase and revocation of an ancestor whose mark moved past what `current` read;
    /// `None` where no mark moved.
    async fn remasked(&self, current: &LineageErasures) -> rtdb_types::Result<Option<Arc<LineageErasures>>>;
}

/// Every erased `(table, iid)` of a lineage chain, with the latest admission time of an erase that named it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageErasures {
    tables: BTreeMap<TableRef, ErasedIids>,
    /// The tables an erase issued by another database of the chain names, each with the latest such erase's `t_e`: no
    /// `Erase` of this database's own log drops their column sketches, which may hold its subjects' values.
    inherited: BTreeMap<TableRef, Timestamp>,
    /// The newest entry read of the reading database's own ledger, and of each other ledger by database id.
    own_read_through: Option<u64>,
    read_through: BTreeMap<[u8; 16], u64>,
    /// The in-flight deadline each erase recorded, by its admission time: the earliest where two share one.
    inflight_until: BTreeMap<Timestamp, Timestamp>,
    /// The revoked custody groups: every protected version that names one in its group cell reads as absent, whether
    /// or not a placement records it.
    revoked_groups: BTreeSet<[u8; 16]>,
}

/// One table's masks: its erased iids, each with the latest erase mark at or below which its versions read as absent,
/// and the exact versions revoked custody groups placed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedIids {
    erased: BTreeMap<Iid, EraseMark>,
    revoked: BTreeMap<Iid, BTreeSet<RevokedVersion>>,
}

/// Where an erase sits in its database's event order, `(system time, ordinal)` compared lexicographically: it covers
/// every version at or below it, so a put later in the same system time re-inserts its entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EraseMark {
    pub time: Timestamp,
    pub ordinal: u64,
}

impl EraseMark {
    /// Whether this erase covers a version at `system_from` with event ordinal `ordinal`.
    pub fn covers(self, system_from: Timestamp, ordinal: u64) -> bool { (system_from, ordinal) <= (self.time, self.ordinal) }
}

/// One version a revoked custody group placed, named by the system time and valid time it was written with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RevokedVersion {
    pub system_from: Timestamp,
    pub valid: Interval,
}

/// What a page whose key is lost holds, as its unsealed summary bounds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingPage {
    /// The least and greatest iid the page holds.
    pub iids: (Iid, Iid),
    /// The least and greatest system time of its versions.
    pub system_from: (Timestamp, Timestamp),
    /// The least valid-from and greatest valid-to of its versions.
    pub valid: (Timestamp, Timestamp),
}

impl ErasedIids {
    /// Whether a non-erase version of `iid` at `system_from` and event ordinal `ordinal`, valid over `valid`, reads as
    /// absent: an erase covers it, or a revoked custody group placed exactly it.
    pub fn hides(&self, iid: Iid, system_from: Timestamp, ordinal: u64, valid: Interval) -> bool {
        self.erases(iid, system_from, ordinal)
            || self.revoked.get(&iid).is_some_and(|versions| versions.contains(&RevokedVersion { system_from, valid }))
    }

    /// Whether an erase covers a non-erase version of `iid` at `system_from` and event ordinal `ordinal`.
    /// A flush materialises these and never a revocation, which hides one version rather than all those below it.
    pub fn erases(&self, iid: Iid, system_from: Timestamp, ordinal: u64) -> bool {
        self.erased.get(&iid).is_some_and(|mark| mark.covers(system_from, ordinal))
    }

    /// Whether a revoked custody group placed a version of `iid` written at `system_from`, whatever its valid time.
    pub fn revokes_at(&self, iid: Iid, system_from: Timestamp) -> bool {
        self.revoked.get(&iid).is_some_and(|versions| versions.iter().any(|version| version.system_from == system_from))
    }

    pub fn marks(&self) -> impl Iterator<Item = (Iid, EraseMark)> + '_ {
        self.erased.iter().map(|(iid, mark)| (*iid, *mark))
    }

    pub fn t_e(&self, iid: Iid) -> Option<Timestamp> { self.erased.get(&iid).map(|mark| mark.time) }

    /// The latest erase mark of `iid`, at or below which its versions read as absent.
    pub fn mark(&self, iid: Iid) -> Option<EraseMark> { self.erased.get(&iid).copied() }

    /// The erased iids with their `t_e`; revoked versions are not among them.
    pub fn iter(&self) -> impl Iterator<Item = (Iid, Timestamp)> + '_ { self.erased.iter().map(|(iid, mark)| (*iid, mark.time)) }

    pub fn is_empty(&self) -> bool { self.erased.is_empty() && self.revoked.is_empty() }

    /// Whether these masks hide every version `page` may hold, so that its lost key is explained.
    /// The summary names only the page's extreme iids, so a page of more than one iid is never explained: an iid between
    /// them may be unmasked.
    fn explain(&self, page: &MissingPage) -> bool {
        let (iid, upper) = page.iids;
        if iid != upper { return false; }
        let (oldest, newest) = page.system_from;
        if self.erased.get(&iid).is_some_and(|mark| mark.covers(newest, u64::MAX)) { return true; }
        oldest == newest && Interval::new(page.valid.0, page.valid.1).is_ok_and(|valid| {
            self.revoked.get(&iid).is_some_and(|versions| versions.contains(&RevokedVersion { system_from: oldest, valid }))
        })
    }
}

impl LineageErasures {
    /// The erasures of a chain with no erase, shared so that a snapshot carries them for nothing.
    pub fn none() -> Arc<Self> {
        static NONE: std::sync::OnceLock<Arc<LineageErasures>> = std::sync::OnceLock::new();
        Arc::clone(NONE.get_or_init(|| Arc::new(Self::default())))
    }

    /// Adds one erase's subjects, each covered through its erase's ordinal at the admission time.
    pub fn add(&mut self, subjects: &ErasedSubjects) {
        for (table, iids) in &subjects.tables {
            for (iid, ordinal) in iids { self.erase_through(table, *iid, EraseMark { time: subjects.t_e, ordinal: *ordinal }); }
        }
    }

    /// Masks every version of `iid` in `table` at or below `mark`.
    pub fn erase_through(&mut self, table: &TableRef, iid: Iid, mark: EraseMark) {
        let latest = self.tables.entry(table.clone()).or_default().erased.entry(iid).or_insert(mark);
        *latest = (*latest).max(mark);
    }

    /// Adds every erase `other` holds.
    pub fn extend(&mut self, other: &Self) {
        for (t_e, until) in &other.inflight_until {
            self.record_inflight_until(*t_e, *until);
        }
        for (table, iids) in &other.tables {
            let erased = self.tables.entry(table.clone()).or_default();
            for (iid, mark) in &iids.erased {
                let latest = erased.erased.entry(*iid).or_insert(*mark);
                *latest = (*latest).max(*mark);
            }
            for (iid, versions) in &iids.revoked {
                erased.revoked.entry(*iid).or_default().extend(versions.iter().copied());
            }
        }
        self.revoked_groups.extend(other.revoked_groups.iter().copied());
    }

    /// Adds every erase `other`, another database's ledger, holds, as erases this database's own log never folds.
    pub fn extend_inherited(&mut self, other: &Self) {
        self.extend(other);
        for (table, iids) in &other.tables {
            let Some(latest) = iids.erased.values().max().map(|mark| mark.time) else { continue };
            let t_e = self.inherited.entry(table.clone()).or_insert(latest);
            *t_e = (*t_e).max(latest);
        }
    }

    /// Records that the reading database's own ledger was read through its newest entry, `newest`.
    pub fn read_own_through(&mut self, newest: Option<u64>) { self.own_read_through = newest; }

    /// Records that the ledger of `database`, another of the chain, was read through its newest entry, `newest`.
    pub fn read_through(&mut self, database: [u8; 16], newest: Option<u64>) {
        match newest {
            Some(newest) => { self.read_through.insert(database, newest); }
            None => { self.read_through.remove(&database); }
        }
    }

    /// Records that the erase admitted at `t_e` serves no work opened before it past `until`.
    pub fn record_inflight_until(&mut self, t_e: Timestamp, until: Timestamp) {
        let recorded = self.inflight_until.entry(t_e).or_insert(until);
        *recorded = (*recorded).min(until);
    }

    /// The earliest in-flight deadline of an erase these masks hold and `held` does not: an iid `held` masks through
    /// an earlier `t_e`, or not at all. Each erase's own recorded deadline counts, and `unrecorded` gives one for an
    /// erase that recorded none. Masks that read every ledger through the same entries hold the same erases.
    ///
    /// An iid keeps only the latest `t_e` that names it, so the erases of it `held` misses are not told apart from the
    /// others admitted in between: every deadline recorded for a `t_e` above what `held` masks it through, up to the
    /// retained one, counts. That is never later than the earliest missed erase's own.
    pub fn earliest_unheld_deadline(&self, held: &Self, unrecorded: impl Fn(Timestamp) -> Timestamp) -> Option<Timestamp> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        if self.own_read_through == held.own_read_through && self.read_through == held.read_through { return None; }
        let missed: BTreeSet<(Option<Timestamp>, Timestamp)> = self.tables.iter().flat_map(|(table, iids)| {
            let held = held.tables.get(table);
            iids.erased.iter().map(|(iid, mark)| (iid, &mark.time)).filter_map(move |(iid, t_e)| {
                let through = held.and_then(|held| held.t_e(*iid));
                through.is_none_or(|through| through < *t_e).then_some((through, *t_e))
            })
        }).collect();
        missed.into_iter().filter_map(|(through, t_e)| {
            let from = through.map_or(Unbounded, Excluded);
            let retained = self.inflight_until.get(&t_e).copied().unwrap_or_else(|| unrecorded(t_e));
            self.inflight_until.range((from, Included(t_e))).map(|(_, until)| *until).chain([retained]).min()
        }).min()
    }

    /// Whether these masks hold the erase at `at` of the reading database's history, which before each fork of
    /// `ancestors` is that ancestor's: the ledger it owes an entry to was read through `at`.
    /// An erase whose entry is not yet written, or not yet read, is in no mask.
    pub fn hold_erase_at(&self, ancestors: &[Ancestor], at: u64) -> bool {
        let mut owner = None;
        for ancestor in ancestors {
            if at > ancestor.forked_at { break; }
            owner = Some(ancestor.database_id);
        }
        let through = match owner {
            None => self.own_read_through,
            Some(database) => self.read_through.get(&database).copied(),
        };
        through.is_some_and(|through| through >= at)
    }

    /// Whether an erase another database issued names `table`, so that its column sketches may hold an erased value.
    pub fn inherits_erase_of(&self, table: &TableRef) -> bool { self.inherited.contains_key(table) }

    /// The latest admission time of an erase another database issued that names `table`.
    pub fn inherited_t_e(&self, table: &TableRef) -> Option<Timestamp> { self.inherited.get(table).copied() }

    /// `table`'s erased iids; `None` while no erase of the chain named the table.
    pub fn table(&self, table: &TableRef) -> Option<&ErasedIids> {
        self.tables.get(table).filter(|iids| !iids.is_empty())
    }

    /// Whether a non-erase version of `iid` in `table` at `system_from` and event ordinal `ordinal`, valid over `valid`,
    /// reads as absent.
    pub fn hides(&self, table: &TableRef, iid: Iid, system_from: Timestamp, ordinal: u64, valid: Interval) -> bool {
        self.table(table).is_some_and(|iids| iids.hides(iid, system_from, ordinal, valid))
    }

    /// Masks the one version of `iid` in `table` a revoked custody group placed, written at `system_from` and valid
    /// over `valid`, which reads as absent at every cut.
    pub fn mask_revoked(&mut self, table: &TableRef, iid: Iid, version: RevokedVersion) {
        self.tables.entry(table.clone()).or_default().revoked.entry(iid).or_default().insert(version);
    }

    /// Masks every protected version whose group cell names `group`, a revoked custody group, at every cut.
    pub fn mask_revoked_group(&mut self, group: [u8; 16]) { self.revoked_groups.insert(group); }

    /// The revoked custody groups whose protected versions read as absent.
    pub fn revoked_groups(&self) -> &BTreeSet<[u8; 16]> { &self.revoked_groups }

    /// Whether `event`, a version of `table`, reads as absent: an erase or a revocation hides it, or it is a protected
    /// version of a revoked custody group. An erase itself is never hidden.
    pub fn hides_event(&self, table: &TableRef, event: &StoredEvent) -> bool {
        if matches!(event.operation, StoredOperation::Erase) { return false; }
        self.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time)
            || !self.revoked_groups.is_empty()
                && custody_group(event).is_some_and(|group| self.revoked_groups.contains(&group))
    }

    /// Whether the masks hide every version a page of `table` whose key is lost may hold.
    pub fn explains(&self, table: &TableRef, page: &MissingPage) -> bool {
        self.table(table).is_some_and(|iids| iids.explain(page))
    }

    pub fn is_empty(&self) -> bool { self.tables.values().all(ErasedIids::is_empty) }

    /// How many `(table, iid)` subjects its erases name.
    pub fn subjects(&self) -> usize { self.tables.values().map(|iids| iids.erased.len()).sum() }

    /// One table's erases grouped by mark, each the set of iids whose latest erase it is.
    pub fn by_mark(&self, table: &TableRef) -> BTreeMap<EraseMark, BTreeSet<Iid>> {
        let mut grouped: BTreeMap<EraseMark, BTreeSet<Iid>> = BTreeMap::new();
        for (iid, mark) in self.table(table).into_iter().flat_map(|iids| iids.erased.iter()) {
            grouped.entry(*mark).or_default().insert(*iid);
        }
        grouped
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn erase(t_e: i64, table: &TableRef, iids: &[u8]) -> ErasedSubjects {
        ErasedSubjects { t_e: Timestamp(t_e), tables: BTreeMap::from([(table.clone(), iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]) }
    }

    #[test]
    fn an_iid_reads_absent_through_its_latest_erase_and_present_after_it() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let mut erased = LineageErasures::default();
        erased.add(&erase(10, &docs, &[1, 2]));
        erased.add(&erase(30, &docs, &[2]));
        let mut ancestor = LineageErasures::default();
        ancestor.add(&erase(20, &docs, &[1]));
        erased.extend(&ancestor);
        assert!(!erased.inherits_erase_of(&docs), "a ledger merged as the database's own is not inherited");
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&ancestor);
        assert!(descendant.inherits_erase_of(&docs));
        assert!(!descendant.inherits_erase_of(&notes));
        assert_eq!(descendant.inherited_t_e(&docs), Some(Timestamp(20)));
        assert_eq!(erased.inherited_t_e(&docs), None, "a database's own erases are folded from its log");

        let all = Interval::ALL;
        assert!(erased.hides(&docs, Iid([1; 16]), Timestamp(20), 0, all));
        assert!(!erased.hides(&docs, Iid([1; 16]), Timestamp(21), 0, all), "a version after the latest erase is new data");
        assert!(erased.hides(&docs, Iid([2; 16]), Timestamp(30), 0, all));
        assert!(!erased.hides(&docs, Iid([3; 16]), Timestamp(0), 0, all));
        assert!(!erased.hides(&notes, Iid([1; 16]), Timestamp(0), 0, all), "an erase names its table");
        assert_eq!(erased.by_mark(&docs), BTreeMap::from([
            (EraseMark { time: Timestamp(20), ordinal: u64::MAX }, BTreeSet::from([Iid([1; 16])])),
            (EraseMark { time: Timestamp(30), ordinal: u64::MAX }, BTreeSet::from([Iid([2; 16])])),
        ]));
        assert!(LineageErasures::none().is_empty());
    }

    #[test]
    fn an_erase_masks_the_versions_ordered_at_or_below_it_and_keeps_a_later_put_at_its_own_time() {
        let docs = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let mut masks = LineageErasures::default();
        masks.erase_through(&docs, iid, EraseMark { time: Timestamp(32), ordinal: 1 });
        let all = Interval::ALL;
        assert!(masks.hides(&docs, iid, Timestamp(32), 0, all), "an earlier ordinal at the erase's time");
        assert!(!masks.hides(&docs, iid, Timestamp(32), 2, all), "a later ordinal at the erase's time re-inserts");
        assert!(masks.hides(&docs, iid, Timestamp(31), u64::MAX, all));
        assert!(!masks.explains(&docs, &MissingPage {
            iids: (iid, iid), system_from: (Timestamp(30), Timestamp(32)), valid: (Timestamp(0), Timestamp(100)),
        }), "a lost page may hold a later put at the erase's time");
    }

    #[test]
    fn a_ledger_erase_masks_through_its_own_ordinal_and_keeps_a_later_put_at_its_time() {
        let docs = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let mut ancestor = LineageErasures::default();
        ancestor.add(&ErasedSubjects { t_e: Timestamp(32), tables: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, 1)]))]) });
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&ancestor);
        let all = Interval::ALL;
        assert!(descendant.hides(&docs, iid, Timestamp(32), 0, all), "a put ordered before the erase");
        assert!(!descendant.hides(&docs, iid, Timestamp(32), 2, all), "a put ordered after the erase re-inserts");
        assert_eq!(descendant.by_mark(&docs), BTreeMap::from([(EraseMark { time: Timestamp(32), ordinal: 1 }, BTreeSet::from([iid]))]));
    }

    #[test]
    fn an_erase_is_held_once_the_ledger_of_the_database_whose_history_holds_it_was_read_through_it() {
        let (parent, grandparent) = ([1; 16], [2; 16]);
        let ancestors = [Ancestor { database_id: parent, forked_at: 20 }, Ancestor { database_id: grandparent, forked_at: 10 }];
        let mut masks = LineageErasures::default();
        assert!(!masks.hold_erase_at(&ancestors, 30), "no ledger read");
        masks.read_own_through(Some(30));
        masks.read_through(parent, Some(25));
        masks.read_through(grandparent, Some(5));
        assert!(masks.hold_erase_at(&ancestors, 30));
        assert!(!masks.hold_erase_at(&ancestors, 31), "an erase whose entry the own ledger was not read through");
        assert!(masks.hold_erase_at(&ancestors, 15), "before the fork, the parent's history");
        assert!(!masks.hold_erase_at(&ancestors, 8), "before the parent's fork, the grandparent's, read only through 5");
        assert!(!masks.hold_erase_at(&[], 31));
    }

    fn valid(lower: i64, upper: i64) -> Interval { Interval::from_micros(lower, upper).unwrap() }

    #[test]
    fn a_revoked_version_hides_itself_and_not_a_later_version_of_its_entity() {
        let docs = TableRef::new("public", "docs");
        let mut masks = LineageErasures::default();
        masks.mask_revoked(&docs, Iid([1; 16]), RevokedVersion { system_from: Timestamp(10), valid: valid(0, 100) });
        assert!(masks.hides(&docs, Iid([1; 16]), Timestamp(10), 0, valid(0, 100)));
        assert!(!masks.hides(&docs, Iid([1; 16]), Timestamp(20), 0, valid(0, 100)), "a later version written outside the group");
        assert!(!masks.hides(&docs, Iid([1; 16]), Timestamp(10), 0, valid(50, 100)), "another version of the same transaction");
        assert!(!masks.hides(&docs, Iid([1; 16]), Timestamp(5), 0, valid(0, 100)), "an earlier version");
        assert!(masks.by_mark(&docs).is_empty(), "a revocation is no erase a merge or a flush materialises");
        assert_eq!(masks.subjects(), 0);
        assert!(!masks.table(&docs).unwrap().erases(Iid([1; 16]), Timestamp(10), 0));
    }

    #[test]
    fn a_version_naming_a_revoked_group_is_hidden_whether_or_not_a_placement_records_it() {
        use rtdb_types::{StructFields, Value};
        let docs = TableRef::new("public", "docs");
        let version = |group: Option<[u8; 16]>, operation: fn(StructFields<Value>) -> StoredOperation| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, recency: None,
            operation: operation(StructFields::from_iter(group.map(|group| {
                (rtdb_format::CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec()))
            }))),
        };
        let mut masks = LineageErasures::default();
        masks.mask_revoked_group([5; 16]);
        assert!(masks.hides_event(&docs, &version(Some([5; 16]), StoredOperation::Put)));
        assert!(!masks.hides_event(&docs, &version(Some([6; 16]), StoredOperation::Put)), "another group");
        assert!(!masks.hides_event(&docs, &version(None, StoredOperation::Put)), "an unprotected version");
        assert!(masks.is_empty(), "a revoked group is no erase a merge or a flush materialises");
    }

    #[test]
    fn a_lost_page_is_explained_only_where_every_version_it_may_hold_is_masked() {
        let docs = TableRef::new("public", "docs");
        let mut masks = LineageErasures::default();
        masks.add(&erase(20, &docs, &[1, 3]));
        masks.mask_revoked(&docs, Iid([2; 16]), RevokedVersion { system_from: Timestamp(10), valid: valid(0, 100) });
        let page = |lower: u8, upper: u8, system_from: (i64, i64), valid: (i64, i64)| MissingPage {
            iids: (Iid([lower; 16]), Iid([upper; 16])),
            system_from: (Timestamp(system_from.0), Timestamp(system_from.1)),
            valid: (Timestamp(valid.0), Timestamp(valid.1)),
        };
        assert!(masks.explains(&docs, &page(1, 1, (5, 20), (0, 100))), "every version of the one iid is erased");
        assert!(!masks.explains(&docs, &page(1, 1, (5, 21), (0, 100))), "a version after the erase is new data");
        assert!(!masks.explains(&docs, &page(1, 3, (5, 20), (0, 100))), "an iid between the extremes may be unmasked");
        assert!(masks.explains(&docs, &page(2, 2, (10, 10), (0, 100))), "the page holds only the revoked version");
        assert!(!masks.explains(&docs, &page(2, 2, (10, 30), (0, 100))), "a later version of the revoked entity is unmasked");
        assert!(!masks.explains(&docs, &page(2, 2, (10, 10), (0, 50))), "another version of the revoking transaction");
    }
}
