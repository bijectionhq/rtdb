//! What a register can lose, by the discipline of its family.

use super::write_discipline::WriteDiscipline;
use vstd::prelude::*;

verus! {

/// WRITE-DISCIPLINE-1: whatever is asked of a register after its create, one that is written once never holds another
/// value, and one that is never deleted always holds a value. `None` asks for a deletion.
fn a_register_loses_only_what_its_discipline_gives_up(
    discipline: WriteDiscipline, created: u64, asked: &Vec<Option<u64>>,
) -> (out: Option<u64>)
    ensures
        discipline is CreateOnly ==> out == Some(created),
        discipline is CreateThenDelete ==> out is None || out == Some(created),
        discipline is Cas ==> out is Some,
{
    let mut held = Some(created);
    let mut i: usize = 0;
    while i < asked.len()
        invariant
            i <= asked@.len(),
            discipline is CreateOnly ==> held == Some(created),
            discipline is CreateThenDelete ==> held is None || held == Some(created),
            discipline is Cas ==> held is Some,
        decreases asked@.len() - i,
    {
        match asked[i] {
            Some(value) => { if discipline.allows_replace() { held = Some(value); } }
            None => { if discipline.allows_delete() { held = None; } }
        }
        i += 1;
    }
    held
}

}
