//! What a reading of the chain's masking marks is sure to know.

use crate::mark_age::{AncestorMarks, MarkSource, known_through, source};
use vstd::prelude::*;

verus! {

/// `marked` are the erases that a reading of one database's mark from `from` at `began` has. An erase was acknowledged at `told`
/// only after the mark was raised over it.
pub(crate) open spec fn has(marked: Set<u64>, from: MarkSource, began: int, lease: nat, erase: u64, told: int) -> bool {
    told <= known_through(from, began, lease) ==> marked.contains(erase)
}

/// LAW: a reading that may take held marks knows each acknowledged erase of the database itself, and one of an ancestor once
/// the lease has passed since.
pub(crate) fn a_leased_reading_knows_its_own_erases_at_once(
    own: bool, began: Ghost<int>, lease: Ghost<nat>, erase: Ghost<u64>, told: Ghost<int>, marked: Ghost<Set<u64>>,
) -> (out: MarkSource)
    requires
        told@ <= began@,
        !own ==> told@ <= began@ - lease@,
    ensures
        has(marked@, out, began@, lease@, erase@, told@) ==> marked@.contains(erase@),
{
    source(own, AncestorMarks::Leased)
}

/// LAW: an answer that was read under `under` and is then cleared hides every erase that was acknowledged before the check
/// began, the database's own and an ancestor's alike. The check reads all marks afresh, and refuses where it finds an erase that
/// `under` lacks.
pub(crate) fn a_cleared_answer_hides_what_was_acknowledged(
    own: bool, began: Ghost<int>, lease: Ghost<nat>, erase: Ghost<u64>, told: Ghost<int>, marked: Ghost<Set<u64>>, under: Ghost<Set<u64>>,
) -> (out: MarkSource)
    requires
        told@ <= began@,
        marked@.subset_of(under@),
    ensures
        has(marked@, out, began@, lease@, erase@, told@) ==> under@.contains(erase@),
{
    source(own, AncestorMarks::Fresh)
}

}
