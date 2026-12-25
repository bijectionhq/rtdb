//! The rows that a census holds, and the calendar of when each of them counts otherwise.
//!
//! A row with a valid time in the future changes its count without a write. The calendar names the first such time of each
//! row, and a fold that advances asks it alone. So a row that the calendar misses keeps a wrong count, and a time that
//! outlives its row stops the fold. [`hold`] and [`forget`] change the rows and the calendar in one step, for a commit and
//! for a replay. A restore holds the rows already and lays the calendar anew with [`schedule`].
//!
//! The Verus area `census_rows` proves it. That `imbl::OrdMap` is a map and `imbl::OrdSet` a set is its premise, as
//! [`rtdb_value::keyed`] says.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::keyed::{Contained, Tables};
use rtdb_value::{keyed::{Members, Rows}, timestamp::Timestamp};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait ShownRow {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<R> ShownRow for R {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(crate) trait ShownRow {
    /// When it first counts otherwise than now.
    spec fn next(&self) -> Option<Timestamp>;
}

pub(crate) open spec fn next_of<R: ShownRow>(held: Option<R>) -> Option<Timestamp> {
    match held { Some(row) => row.next(), None => None }
}

pub(crate) open spec fn reads_next<R: ShownRow, F: Fn(&R) -> Option<Timestamp>>(next_change: F) -> bool {
    &&& forall|row: &R| #[trigger] next_change.requires((row,))
    &&& forall|row: &R, out: Option<Timestamp>| #[trigger] next_change.ensures((row,), out) ==> out == row.next()
}

/// The calendar names each row at the time when it next counts otherwise, and nothing else.
pub(crate) open spec fn in_step<K, R: ShownRow, Held: Tables<K, R>, Times: Contained<(Timestamp, K)>>(rows: Held, times: Times) -> bool {
    forall|time: Timestamp, id: K| #[trigger] times.has((time, id)) <==> next_of(rows.held(id)) == Some(time)
}

/// A row that counts neither now nor later is not held.
pub(crate) open spec fn kept<R: ShownRow>(row: R, counts: bool) -> Option<R> {
    if row.next() is Some || counts { Some(row) } else { None }
}

}

/// Enters `id` at the time when the row next counts otherwise, if it ever does.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    forall|time: Timestamp, other: K| #[trigger] final(times).has((time, other))
        == (old(times).has((time, other)) || other == id && next == Some(time)),
))]
pub(super) fn schedule<K: Copy, Times: Members<(Timestamp, K)>>(times: &mut Times, id: K, next: Option<Timestamp>) {
    if let Some(time) = next { times.enter((time, id)); }
}

/// Forgets the row `id` and its time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires in_step(*old(rows), *old(times)), reads_next(next_change),
    ensures
        in_step(*final(rows), *final(times)),
        forall|other: K| #[trigger] final(rows).held(other) == if other == id { None } else { old(rows).held(other) },
))]
pub(super) fn forget<K: Copy, R: ShownRow, Held: Rows<K, R>, Times: Members<(Timestamp, K)>, F: Fn(&R) -> Option<Timestamp>>(
    rows: &mut Held, times: &mut Times, id: K, next_change: F,
) {
    let next = match rows.get(&id) {
        Some(row) => next_change(row),
        None => None,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(next == next_of(rows.held(id))); }
    if let Some(time) = next { times.leave(&(time, id)); }
    rows.take(&id);
}

/// Holds `row` as the row `id` in place of what was held there, and names it in the calendar. A row that counts neither now
/// nor later is let go.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires in_step(*old(rows), *old(times)), reads_next(next_change),
    ensures
        in_step(*final(rows), *final(times)),
        forall|other: K| #[trigger] final(rows).held(other) == if other == id { kept(row, counts) } else { old(rows).held(other) },
))]
pub(super) fn hold<K: Copy, R: ShownRow, Held: Rows<K, R>, Times: Members<(Timestamp, K)>, F: Fn(&R) -> Option<Timestamp>>(
    rows: &mut Held, times: &mut Times, id: K, row: R, counts: bool, next_change: F,
) {
    let next = match rows.get(&id) {
        Some(held) => next_change(held),
        None => None,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(next == next_of(rows.held(id))); }
    if let Some(time) = next { times.leave(&(time, id)); }
    let row_next = next_change(&row);
    schedule(times, id, row_next);
    if row_next.is_some() || counts { rows.set(id, row); } else { rows.take(&id); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::census::RowId;
    use rtdb_value::id::Iid;

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Line { now: bool, next: Option<i64> }

    impl Line {
        fn next_change(&self) -> Option<Timestamp> { self.next.map(Timestamp) }
    }

    #[test]
    fn the_calendar_names_what_the_rows_say_after_every_change() {
        let mut rows = imbl::OrdMap::<RowId, Line>::new();
        let mut times = imbl::OrdSet::<(Timestamp, RowId)>::new();
        let id = |row: u8| (Iid::MIN, Iid([row; 16]));
        for step in 0..60_u8 {
            let row = Line { now: step % 3 == 0, next: (step % 4 != 1).then_some(i64::from(step % 5)) };
            if step % 7 == 6 {
                forget(&mut rows, &mut times, id(step % 6), Line::next_change);
            } else {
                hold(&mut rows, &mut times, id(step % 6), row, row.now, Line::next_change);
            }
            assert!(rows.values().all(|row| row.now || row.next.is_some()));
            let named = rows.iter().filter_map(|(&id, row)| Some((row.next_change()?, id))).collect::<imbl::OrdSet<_>>();
            assert_eq!(times, named);
        }
    }
}
