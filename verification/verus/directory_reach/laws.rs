use vstd::prelude::*;

use crate::reach_step::{cell_reach, pool_reach, same_owner, CellHeld, CellRead, PoolHeld};

verus! {

/// Distinct adjacent names cannot repeat a name across the intervening measurement.
fn census_names_do_not_repeat(a: &[u8], b: &[u8], c: &[u8]) {
    let first = crate::census_step::names_advance(a, b);
    let second = crate::census_step::names_advance(b, c);
    if first && second {
        proof {
            crate::lex::transitive(a@, b@, c@);
            crate::lex::order(a@, c@);
        }
        assert(a@ != c@);
    }
}

/// A batch slot cannot supply the answer of a different database.
fn one_census_database(a: &[u8], b: &[u8], answered: &[u8]) {
    let first = crate::census_step::slot(a, answered, Some(1u8));
    let second = crate::census_step::slot(b, answered, Some(1u8));
    assert(first is Some && second is Some ==> a@ == b@);
}

/// Without a capability of this cell and this pool nothing of the pool is served, whatever else holds.
pub(crate) fn no_other_capability_reads_a_pool(asked: bool, held: Option<PoolHeld>)
    requires held is None || !held->0.cell || !held->0.pool,
{
    let out = pool_reach(asked, held);
    assert(!(out is Served) && !(out is Unjudged));
}

/// Rights that nobody could judge serve nothing.
pub(crate) fn an_unjudged_right_serves_nothing(asked: bool, cell: bool, pool: bool) {
    let out = pool_reach(asked, Some(PoolHeld { cell, pool, reads: None }));
    assert(!(out is Served));
}

/// The envelope is the only cell read open at this gate without a capability.
/// A capability can obtain it only in its own cell, including one restricted to a pool or label.
pub(crate) fn envelope_scope(read: CellRead, held: CellHeld) {
    let configured = cell_reach(read, None);
    let capacity = cell_reach(CellRead::Envelope, Some(held));
    assert(configured <==> (read is Envelope));
    assert(capacity == held.cell);
}

/// A capability of another cell reaches no read of this one.
pub(crate) fn no_capability_of_another_cell_reaches_a_read(read: CellRead, held: CellHeld)
    requires !held.cell,
{
    let out = cell_reach(read, Some(held));
    assert(!out);
}

/// What names every database of the cell is never open to a ceiling of one pool, or to a caller without a capability.
pub(crate) fn the_journal_is_open_to_a_whole_cell_alone(held: Option<CellHeld>)
    requires held is None || !held->0.cell_wide,
{
    let out = cell_reach(CellRead::Journal, held);
    assert(!out);
}

/// A feed that is open on one owner never goes on under another.
pub(crate) fn a_feed_stays_with_its_owner(open: u32, now: u32, same_database: bool)
    requires open != now || !same_database,
{
    let out = same_owner(Some(open), now, same_database);
    assert(!out);
}

}
