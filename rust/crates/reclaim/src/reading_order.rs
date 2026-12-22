//! When the answer of a walk over a family counts.
//!
//! A walk reads one database after another while forks are born and databases end, so its readings hold only in an order.
//! [`again`] is that order, for every walk that decides what nobody reads: [`crate::reach()`], the paged walk of a collection
//! pass and [`crate::OutsideWalk`]. `RTDB.System.Compose.BornFork` says why each rule is needed, and
//! `verification/verus/reclaim_kernel_step` proves that readings out of this order are never `Settled`.
#![allow(unexpected_cfgs)]

use rtdb_blob::{Observed, ReadSince};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a reading of its roots said of one database.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Word {
    /// It keeps what its roots name.
    Rooted,
    /// No root object was found and nothing refused its birth.
    Rootless,
    /// It ended. A successor can have taken over the catalog that it was born on.
    Ended,
}

/// The place of each half of one database's reading: its roots, and the list of the births from its catalogs.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Reading {
    pub word: Word,
    pub read: ReadSince,
    pub answered: Observed,
    pub list: ReadSince,
    pub listed: Observed,
}

#[cfg(not(verus_keep_ghost))]
impl Reading {
    pub fn of<T, U>(word: Word, roots: &rtdb_blob::Dated<T>, births: &rtdb_blob::Dated<U>) -> Self {
        Self { word, read: roots.since(), answered: roots.answered(), list: births.since(), listed: births.answered() }
    }
}

/// The list of the reading at `owner` names the database of the reading at `child`.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Named { pub owner: usize, pub child: usize }

/// What a walk that has visited everyone it found does next.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Again<T> {
    /// Its answer counts.
    Settled,
    /// The births of these are listed again, and can name a database that was not visited yet.
    List(Vec<T>),
    /// These had no root, and are read again.
    Read(Vec<T>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A birth is recorded before the root that it was taken from may go. A list read first could miss both.
pub open spec fn listed_after_its_roots(readings: Seq<Reading>, at: int) -> bool {
    readings[at].list.place() > readings[at].answered.place()
}

/// A lost database that never flushed lets its files go once its successor has a root. That successor was born on the same
/// catalog, so the owner of the catalog names it beside the lost one, and a list from before the end can lack it.
pub open spec fn listed_after_an_end(readings: Seq<Reading>, name: Named) -> bool {
    readings[name.child as int].word is Ended ==>
        readings[name.owner as int].list.place() > readings[name.child as int].answered.place()
}

/// While a fork under way was read its parent's edge may still have kept its files, and gone before the parent was read,
/// with the fork borne in between: then neither reading shows who keeps them. So a database without a root is read after
/// everyone who has one or had one.
pub open spec fn rootless_read_last(readings: Seq<Reading>, at: int) -> bool {
    readings[at].word is Rootless ==> forall|other: int| 0 <= other < readings.len()
        && !((#[trigger] readings[other]).word is Rootless) ==> readings[at].read.place() > readings[other].listed.place()
}

/// **The law of every walk.**
pub open spec fn in_order(readings: Seq<Reading>, named: Seq<Named>) -> bool {
    &&& forall|at: int| 0 <= at < readings.len() ==> #[trigger] listed_after_its_roots(readings, at)
    &&& forall|n: int| 0 <= n < named.len() ==> listed_after_an_end(readings, #[trigger] named[n])
    &&& forall|at: int| 0 <= at < readings.len() ==> #[trigger] rootless_read_last(readings, at)
}

pub open spec fn within(due: Seq<usize>, readings: Seq<Reading>) -> bool {
    forall|k: int| 0 <= k < due.len() ==> #[trigger] due[k] < readings.len()
}

}

/// Judges the readings of a walk with nobody left to visit. A list comes first, because it can name more databases. The parent
/// of a database without a root is not asked for by name, because a birth can be referenced before its register records the
/// parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|n: int| 0 <= n < named@.len() ==>
            (#[trigger] named@[n]).owner < readings@.len() && named@[n].child < readings@.len(),
    ensures
        out is Settled ==> in_order(readings@, named@),
        out matches Again::List(due) ==> due@.len() > 0 && within(due@, readings@),
        out matches Again::Read(due) ==> due@.len() > 0 && within(due@, readings@),
))]
pub fn again(readings: &[Reading], named: &[Named]) -> Again<usize> {
    let mut due: Vec<usize> = Vec::new();
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= readings@.len(),
            within(due@, readings@),
            due@.len() == 0 ==> forall|at: int| 0 <= at < index ==> #[trigger] listed_after_its_roots(readings@, at),
        decreases readings@.len() - index,
    ))]
    while index < readings.len() {
        if !readings[index].list.follows(readings[index].answered) {
            due.push(index);
        }
        index += 1;
    }
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= named@.len(),
            forall|n: int| 0 <= n < named@.len() ==>
                (#[trigger] named@[n]).owner < readings@.len() && named@[n].child < readings@.len(),
            within(due@, readings@),
            due@.len() == 0 ==> forall|at: int| 0 <= at < readings@.len() ==> #[trigger] listed_after_its_roots(readings@, at),
            due@.len() == 0 ==> forall|n: int| 0 <= n < index ==> listed_after_an_end(readings@, #[trigger] named@[n]),
        decreases named@.len() - index,
    ))]
    while index < named.len() {
        let name = named[index];
        if matches!(readings[name.child].word, Word::Ended) && !readings[name.owner].list.follows(readings[name.child].answered) {
            due.push(name.owner);
        }
        index += 1;
    }
    if due.len() > 0 {
        return Again::List(due);
    }

    let mut latest: Option<Observed> = None;
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= readings@.len(),
            forall|other: int| 0 <= other < index && !((#[trigger] readings@[other]).word is Rootless) ==>
                (latest matches Some(last) && readings@[other].listed.place() <= last.place()),
        decreases readings@.len() - index,
    ))]
    while index < readings.len() {
        if !matches!(readings[index].word, Word::Rootless) {
            latest = Some(match latest {
                Some(last) => last.latest(readings[index].listed),
                None => readings[index].listed,
            });
        }
        index += 1;
    }
    let Some(last) = latest else { return Again::Settled };
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= readings@.len(),
            forall|other: int| 0 <= other < readings@.len() && !((#[trigger] readings@[other]).word is Rootless) ==>
                readings@[other].listed.place() <= last.place(),
            within(due@, readings@),
            due@.len() == 0 ==> forall|at: int| 0 <= at < index ==> #[trigger] rootless_read_last(readings@, at),
        decreases readings@.len() - index,
    ))]
    while index < readings.len() {
        if matches!(readings[index].word, Word::Rootless) && !readings[index].read.follows(last) {
            due.push(index);
        }
        index += 1;
    }
    if due.len() > 0 { Again::Read(due) } else { Again::Settled }
}
