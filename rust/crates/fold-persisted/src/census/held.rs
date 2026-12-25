//! The rows that a census holds, and the calendar of when each of them counts otherwise.
//!
//! A row with a valid time in the future changes its count without a write. The calendar names the first such time of each
//! row, and a fold that advances asks it alone. So a row that the calendar misses keeps a wrong count, and a time that
//! outlives its row stops the fold. [`hold`] and [`forget`] change the rows and the calendar in one step, for a commit and
//! for a replay. A restore holds the rows already and lays the calendar anew with [`schedule`].
//!
//! The Verus area `census_rows` proves it. That `imbl::OrdMap` is a map and `imbl::OrdSet` a set is its premise, as in
//! [`crate::keyed`].

#![allow(unexpected_cfgs)]

use crate::keyed::Tables;
use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait ShownRow {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<R> ShownRow for R {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait ShownTimes<K> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K, C> ShownTimes<K> for C {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(crate) trait ShownRow {
    /// When it first counts otherwise than now.
    spec fn next(&self) -> Option<Timestamp>;
    /// Whether it counts now.
    spec fn is_counted(&self) -> bool;
}

pub(crate) trait ShownTimes<K> {
    spec fn has(&self, time: Timestamp, id: K) -> bool;
}

pub(crate) open spec fn next_of<R: ShownRow>(held: Option<R>) -> Option<Timestamp> {
    match held { Some(row) => row.next(), None => None }
}

/// The calendar names each row at the time when it next counts otherwise, and nothing else.
pub(crate) open spec fn in_step<K, R: ShownRow, Held: Tables<K, R>, Times: ShownTimes<K>>(rows: Held, times: Times) -> bool {
    forall|time: Timestamp, id: K| #[trigger] times.has(time, id) <==> next_of(rows.held(id)) == Some(time)
}

/// A row that counts neither now nor later is not held.
pub(crate) open spec fn kept<R: ShownRow>(row: R) -> Option<R> {
    if row.next() is Some || row.is_counted() { Some(row) } else { None }
}

}

/// A row of the census.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) trait Timed: ShownRow {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.next()))]
    fn next_change(&self) -> Option<Timestamp>;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.is_counted()))]
    fn counts(&self) -> bool;
}

/// The rows by their id.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) trait Rows<K, R>: Tables<K, R> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        forall|other: K| #[trigger] final(self).held(other) == if other == *id { None } else { old(self).held(other) },
    ))]
    fn take(&mut self, id: &K);
}

/// The times at which a row counts otherwise.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) trait Calendar<K>: ShownTimes<K> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        forall|at: Timestamp, other: K| #[trigger] final(self).has(at, other) == (old(self).has(at, other) || at == time && other == id),
    ))]
    fn enter(&mut self, time: Timestamp, id: K);

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        forall|at: Timestamp, other: K| #[trigger] final(self).has(at, other) == (old(self).has(at, other) && !(at == time && other == id)),
    ))]
    fn leave(&mut self, time: Timestamp, id: K);
}

/// Believed of `imbl`, as in [`crate::keyed`].
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
mod believed {
    use super::{Calendar, Rows, Tables, Timestamp};
    use crate::census::RowId;

    impl<R: Clone> Tables<RowId, R> for imbl::OrdMap<RowId, R> {
        fn get(&self, id: &RowId) -> Option<&R> { imbl::OrdMap::get(self, id) }
        fn set(&mut self, id: RowId, row: R) { self.insert(id, row); }
    }

    impl<R: Clone> Rows<RowId, R> for imbl::OrdMap<RowId, R> {
        fn take(&mut self, id: &RowId) { self.remove(id); }
    }

    impl Calendar<RowId> for imbl::OrdSet<(Timestamp, RowId)> {
        fn enter(&mut self, time: Timestamp, id: RowId) { self.insert((time, id)); }
        fn leave(&mut self, time: Timestamp, id: RowId) { self.remove(&(time, id)); }
    }
}

/// Enters `id` at the time when `row` next counts otherwise, if it ever does.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    forall|time: Timestamp, other: K| #[trigger] final(times).has(time, other)
        == (old(times).has(time, other) || other == id && row.next() == Some(time)),
))]
pub(super) fn schedule<K: Copy, R: Timed, Times: Calendar<K>>(times: &mut Times, id: K, row: &R) {
    if let Some(time) = row.next_change() { times.enter(time, id); }
}

/// Forgets the row `id` and its time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires in_step(*old(rows), *old(times)),
    ensures
        in_step(*final(rows), *final(times)),
        forall|other: K| #[trigger] final(rows).held(other) == if other == id { None } else { old(rows).held(other) },
))]
pub(super) fn forget<K: Copy, R: Timed, Held: Rows<K, R>, Times: Calendar<K>>(rows: &mut Held, times: &mut Times, id: K) {
    let next = match rows.get(&id) {
        Some(row) => row.next_change(),
        None => None,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(next == next_of(rows.held(id))); }
    if let Some(time) = next { times.leave(time, id); }
    rows.take(&id);
}

/// Holds `row` as the row `id` in place of what was held there, and names it in the calendar. A row that counts neither now
/// nor later is let go.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires in_step(*old(rows), *old(times)),
    ensures
        in_step(*final(rows), *final(times)),
        forall|other: K| #[trigger] final(rows).held(other) == if other == id { kept(row) } else { old(rows).held(other) },
))]
pub(super) fn hold<K: Copy, R: Timed, Held: Rows<K, R>, Times: Calendar<K>>(rows: &mut Held, times: &mut Times, id: K, row: R) {
    let next = match rows.get(&id) {
        Some(held) => held.next_change(),
        None => None,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(next == next_of(rows.held(id))); }
    if let Some(time) = next { times.leave(time, id); }
    schedule(times, id, &row);
    if row.next_change().is_some() || row.counts() { rows.set(id, row); } else { rows.take(&id); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::census::RowId;
    use rtdb_value::id::Iid;

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Line { now: bool, next: Option<i64> }

    impl Timed for Line {
        fn next_change(&self) -> Option<Timestamp> { self.next.map(Timestamp) }
        fn counts(&self) -> bool { self.now }
    }

    #[test]
    fn the_calendar_names_what_the_rows_say_after_every_change() {
        let mut rows = imbl::OrdMap::<RowId, Line>::new();
        let mut times = imbl::OrdSet::<(Timestamp, RowId)>::new();
        let id = |row: u8| (Iid::MIN, Iid([row; 16]));
        for step in 0..60_u8 {
            let row = Line { now: step % 3 == 0, next: (step % 4 != 1).then_some(i64::from(step % 5)) };
            if step % 7 == 6 { forget(&mut rows, &mut times, id(step % 6)); } else { hold(&mut rows, &mut times, id(step % 6), row); }
            assert!(rows.values().all(|row| row.now || row.next.is_some()));
            let named = rows.iter().filter_map(|(&id, row)| Some((row.next_change()?, id))).collect::<imbl::OrdSet<_>>();
            assert_eq!(times, named);
        }
    }
}
