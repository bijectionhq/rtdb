use crate::held_step::Held;
use vstd::prelude::*;

verus! {

/// `after` holds in each kind no more than `before` and `added` together. A record that both have is held once.
spec fn is_joined(before: Held, added: Held, after: Held) -> bool {
    &&& after.rows <= before.rows + added.rows
    &&& after.entries <= before.entries + added.entries
    &&& after.custody <= before.custody + added.custody
    &&& after.closed <= before.closed + added.closed
    &&& after.erases <= before.erases + added.erases
    &&& after.erase_units <= before.erase_units + added.erase_units
    &&& after.resolutions <= before.resolutions + added.resolutions
    &&& after.parts <= before.parts + added.parts
    &&& after.generations <= before.generations + added.generations
}

/// HELD-1: an erase that was let in by its count takes the ledger no further than that count said.
fn an_erase_takes_no_more_than_was_counted(before: Held, added: Held, after: Held)
    requires is_joined(before, added, after), before.total() + added.total() <= usize::MAX,
{
    let (held, more, now) = (before.subjects(), added.subjects(), after.subjects());
    assert(now <= held + more);
}

/// HELD-2: an erase that names no row still costs: its entry, its unit, and what the family owes for it.
fn an_erase_that_reached_no_row_still_counts(units: usize)
    requires 0 < units < 0x1000_0000,
{
    let held = Held {
        rows: 0, entries: 1, custody: 0, closed: units, erases: 1, erase_units: units, resolutions: 0, parts: 0, generations: 0,
    }.subjects();
    assert(held == 2 * units + 2);
}

/// HELD-3: a count that no number holds leaves no room for anything.
fn a_count_past_every_number_is_the_greatest(held: Held)
    requires held.total() > usize::MAX,
{
    let subjects = held.subjects();
    assert(subjects == usize::MAX);
}

}
