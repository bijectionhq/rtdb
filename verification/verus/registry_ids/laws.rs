//! What a registry's ids promise to the artefacts that name a table, a schema or a definition by its id alone.

use crate::id_rule::{Adoption, adoption, next_id};
use vstd::prelude::*;

verus! {

/// `who` has the id `mine`, or none, and `by` is whether `id` is held by `who`, or `None` where nobody holds it.
pub open spec fn told(ids: Map<u32, nat>, who: nat, mine: Option<u32>, id: u32, by: Option<bool>) -> bool {
    &&& by is Some <==> ids.contains_key(id)
    &&& by is Some ==> by->0 == (ids[id] == who)
    &&& mine is Some ==> ids.contains_key(mine->0) && ids[mine->0] == who
}

/// The ids once `who` took `id` for the one it had.
pub open spec fn taken(ids: Map<u32, nat>, who: nat, mine: Option<u32>, id: u32) -> Map<u32, nat> {
    match mine {
        Some(held) => ids.remove(held).insert(id, who),
        None => ids.insert(id, who),
    }
}

/// LAW: whatever a holder takes, every other holder keeps its id. So what an artefact names by an id is never another thing.
fn an_id_never_changes_hands(
    ids: Ghost<Map<u32, nat>>, who: Ghost<nat>, mine: Option<u32>, id: u32, by: Option<bool>, renews: bool, other: Ghost<u32>,
) -> (out: Adoption)
    requires
        told(ids@, who@, mine, id, by), ids@.contains_key(other@), ids@[other@] != who@,
    ensures
        out is Take ==> taken(ids@, who@, mine, id).contains_key(other@) && taken(ids@, who@, mine, id)[other@] == ids@[other@],
{
    adoption(mine, id, by, renews)
}

/// LAW: a schema and a definition keep their id for good, and a table goes only to a higher one.
fn an_id_changes_only_upward(mine: u32, id: u32, by: Option<bool>, renews: bool) -> (out: Adoption)
    ensures
        out is Take ==> renews && mine < id,
        out is Same ==> mine == id,
{
    adoption(Some(mine), id, by, renews)
}

/// LAW: the id that the allocator gives is held by nobody, and a new holder takes it.
fn a_given_id_is_free(ids: Ghost<Map<u32, nat>>, first: u32, mark: u32, highest: Option<u32>) -> (out: Option<u32>)
    requires
        forall|held: u32| #[trigger] ids@.contains_key(held) ==> highest is Some && held <= highest->0,
    ensures
        out is Some ==> !ids@.contains_key(out->0) && first <= out->0 && mark <= out->0,
{
    next_id(first, mark, highest)
}

}
