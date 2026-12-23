//! Laws of the erases that a head accounts for, over the functions that record and tell them.

use super::open::{last_effect, lists, tells, Entry, OpenErases};
use vstd::prelude::*;

verus! {

/// One erase as a head records it: its position, its commit time and its legal deadline.
pub(crate) struct Recorded {
    pub(crate) position: u64,
    pub(crate) now: i64,
    pub(crate) deadline: i64,
}

/// TOLD-ERASES-1: a head records any erases in the order of the log, however many close or join on the way. A reader at any
/// position then learns of every recorded erase above it, or gets no list.
fn a_reader_learns_every_recorded_erase_above(erases: &Vec<Recorded>, inflight: i64, position: u64) -> (out: Option<Vec<(u64, i64)>>)
    requires
        0 <= inflight,
        forall|i: int| 0 <= i < erases.len() ==> 0 < (#[trigger] erases[i]).position,
        forall|i: int, j: int| 0 <= i < j < erases.len() ==> (#[trigger] erases[i]).position < (#[trigger] erases[j]).position,
    ensures
        out matches Some(told) ==> forall|i: int| 0 <= i < erases.len() && position < (#[trigger] erases[i]).position
            ==> tells(told@, erases[i].position),
{
    let mut open = match OpenErases::restored(None, Vec::new()) { Some(open) => open, None => { return None; } };
    let mut n: usize = 0;
    while n < erases.len()
        invariant
            0 <= inflight,
            n <= erases.len(),
            open.wf(),
            open.newest_erase() == if n == 0 { 0 } else { erases[n - 1].position },
            forall|i: int| 0 <= i < n ==> open.knows((#[trigger] erases[i]).position),
            forall|i: int| 0 <= i < erases.len() ==> 0 < (#[trigger] erases[i]).position,
            forall|i: int, j: int| 0 <= i < j < erases.len() ==> (#[trigger] erases[i]).position < (#[trigger] erases[j]).position,
        decreases erases.len() - n,
    {
        let next = open.after(erases[n].position, erases[n].now, erases[n].deadline, inflight);
        assert(next is Some);
        if let Some(next) = next { open = next; }
        n += 1;
    }
    open.told_above(position)
}

/// TOLD-ERASES-2: while an erase is open, the next erase does not refuse a reader that stood right below it, unless entries
/// were joined.
fn an_open_erase_refuses_no_reader_below_it(open: &OpenErases, erase: Recorded, inflight: i64, Ghost(i): Ghost<int>)
    requires
        open.wf(), 0 <= inflight, open.newest_erase() < erase.position,
        0 <= i < open.line().len(), open.line()[i].is_open(erase.now, inflight),
{
    let next = open.after(erase.position, erase.now, erase.deadline, inflight);
    assert(next is Some);
    if let Some(next) = next { assert(!next.has_closed(open.line()[i].start)); }
}

/// TOLD-ERASES-3: an erase that is recorded again changes nothing, so a replay of the log gives the same list.
fn a_repeated_erase_changes_nothing(open: &OpenErases, erase: Recorded, inflight: i64)
    requires open.wf(), 0 <= inflight,
{
    if let Some(next) = open.after(erase.position, erase.now, erase.deadline, inflight) {
        let again = next.after(erase.position, erase.now, erase.deadline, inflight);
        assert(again is None);
    }
}

/// TOLD-ERASES-4: the head names the erase before its newest one, open or closed, unless the two joined. A writer that puts a
/// lost masking mark back therefore asks the ledger for it.
fn the_erase_before_the_newest_is_named(open: &OpenErases, erase: Recorded, inflight: i64)
    requires open.wf(), 0 <= inflight, 0 < open.newest_erase() < erase.position,
{
    if let Some(next) = open.after(erase.position, erase.now, erase.deadline, inflight) {
        let named = next.named(0, u64::MAX);
        assert(next.line().last().start == erase.position ==> lists(named@, open.newest_erase()));
    }
}

/// TOLD-ERASES-5: no erase of the retired prefix takes effect above the version that the feeds start from. `effect` is where
/// this one does: at its own version on the shared history, and else at its reflection, which lies at or below that of the
/// last one because the reflections of one issuer rise.
fn no_retired_erase_takes_effect_later(shared: Option<u64>, through: u64, reflected: Option<u64>, erase: u64, Ghost(effect): Ghost<Option<u64>>) -> (out: Option<u64>)
    requires
        erase <= through,
        (shared matches Some(shared) && erase <= shared) ==> effect == Some(erase),
        !(shared matches Some(shared) && erase <= shared) && effect is Some ==> reflected is Some && effect->0 <= reflected->0,
    ensures effect is Some ==> out is Some && effect->0 <= out->0,
{
    last_effect(shared, through, reflected)
}

}
