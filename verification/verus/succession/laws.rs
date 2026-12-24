//! Whoever goes on from a cut answers for each debt that stood there: he takes it over with its timer, or says who does not.

use super::succession::{
    Fate, Owed, Succession, asked_by_name, inherit, is_final, leads_outside, parent_lives, stands_in_rows, timers,
};
use vstd::prelude::*;

verus! {

/// SUCC-1: after the end of a database nobody is told that its parent still pays, and whoever asks for something by name
/// gets it or a refusal that says why.
fn the_end_of_a_database_leaves_nothing_silent(succession: Succession, owed: Owed)
    requires !parent_lives(succession),
{
    let fate = inherit(succession, owed);
    assert(!(fate matches Fate::Ended(reason) && reason is ParentPays));
    assert(!(fate is Refused));
    assert(asked_by_name(owed) ==> !(fate is Ended));
}

/// SUCC-2: a branch and its parent never both work outside for one debt, and one that takes the database's place never
/// drops it.
fn work_outside_has_one_owner(succession: Succession, owed: Owed)
    requires leads_outside(owed),
{
    let taken = succession.takes_over(owed);
    let fate = inherit(succession, owed);
    assert(succession is Branch ==> !taken);
    assert(!(succession is Branch) ==> fate is TakenOver || fate is Refused);
}

/// SUCC-3: no birth and no restore takes back an erase, a revocation or a copy under a legal hold, whatever its cut.
fn what_is_final_holds_as_at_the_head(succession: Succession, owed: Owed)
    requires is_final(owed),
{
    let fate = inherit(succession, owed);
    assert(fate matches Fate::TakenOver { form, .. } && form is AtHead);
}

/// SUCC-4: whoever holds the rows and definitions of the cut has a timer for the first row that expires and for the end of
/// each prepared index. Whoever takes the database's place has those of its deadlines and conversions, too.
fn every_newborn_has_its_timers(succession: Succession, owed: Owed)
    requires stands_in_rows(owed),
{
    let fate = inherit(succession, owed);
    let armed = timers(succession);
    assert(fate matches Fate::TakenOver { timer, .. } && (timer is FirstExpiry || timer is IndexStages));
    assert(armed.first_expiry && armed.index_stages);
    assert(!(succession is Branch) ==> armed.deadlines && armed.conversions);
}

}
