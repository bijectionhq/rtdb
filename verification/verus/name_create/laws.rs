// Two births and one name.
use crate::create_step::*;
use vstd::prelude::*;

verus! {

/// NAME-CREATE-1: a name goes from one database to another only once the first one has ended.
fn a_name_is_not_taken_from_a_living_database(held: Held, here: bool)
    requires reserved(held) || held is Bound,
{
    let out = create_over(held, false, here, false);
    assert(out is Taken);
}

/// NAME-CREATE-2: whenever a name goes to another database its generation goes on, so an old reader of the name learns it.
fn another_database_has_another_generation(held: Held, here: bool, settled: bool)
    requires !(held is Unknown),
{
    let out = create_over(held, false, here, settled);
    assert(out is Taken || out == Create::Write(Generation::Next));
}

/// NAME-CREATE-3: a birth that is repeated writes nothing over its own reservation.
fn a_repeated_birth_keeps_its_reservation(held: Held, settled: bool)
    requires reserved(held),
{
    let out = create_over(held, true, true, settled);
    assert(out is Keep);
}

/// NAME-CREATE-4: the name of a lost database stays with the successor that continues it.
fn a_successor_keeps_the_name_of_the_lost(settled: bool, here: bool) {
    let out = create_over(Held::Replacing { lost: true }, false, here, settled);
    assert(out is Taken);
}

}
