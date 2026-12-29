// What the copy of a put column relies on.

use crate::cell_rules::*;
use crate::column_type::ColumnKind;
use vstd::prelude::*;

verus! {

pub open spec fn meet(a: ColumnKind, b: ColumnKind, equal: bool) -> bool { a == b && (equal || by_values(walk_spec(a))) }

/// CELL-RULES-1: whether two cells meet does not depend on their order, and two that meet are walked in one way.
fn two_cells_are_walked_alike(a: ColumnKind, b: ColumnKind, equal: bool) -> (out: bool)
    ensures out ==> walk_spec(a) == walk_spec(b), out == meet(b, a, equal),
{
    cells_meet(a, b, equal)
}

/// What stands below the columns of `path`, each with whether it has nulls. `None` where one of them is copied.
#[verifier::opaque]
pub open spec fn below(masked: bool, path: Seq<(Walk, bool)>) -> Option<bool>
    decreases path.len(),
{
    if path.len() == 0 { Some(masked) }
    else {
        let (walk, nulls) = path[0];
        if walk is Runs || walk is Closed || (walk is Union && masked) { None }
        else { below(hides(walk) && (masked || nulls), path.skip(1)) }
    }
}

/// CELL-RULES-2: where a null reaches a column through structs and lists of one length alone, a union there is never handed on
/// as it lies, whatever the columns on the way are.
pub proof fn a_hidden_union_is_copied(masked: bool, path: Seq<(Walk, bool)>)
    requires
        forall|at: int| 0 <= at < path.len() ==> hides((#[trigger] path[at]).0),
        masked || exists|at: int| 0 <= at < path.len() && (#[trigger] path[at]).1,
    ensures below(masked, path) == Some(true),
    decreases path.len(),
{
    reveal(below);
    if path.len() > 0 {
        let (now, rest) = (masked || path[0].1, path.skip(1));
        assert(hides(path[0].0));
        assert forall|at: int| 0 <= at < rest.len() implies hides((#[trigger] rest[at]).0) by { assert(rest[at] == path[at + 1]); }
        if !now {
            let at = choose|at: int| 0 <= at < path.len() && (#[trigger] path[at]).1;
            assert(rest[at - 1] == path[at]);
        }
        a_hidden_union_is_copied(now, rest);
    }
}

/// The walk down one path, as the copy makes it.
fn walk_down(path: &[(Walk, bool)]) -> (out: Option<bool>)
    ensures out == below(false, path@),
{
    let mut masked = false;
    let mut at = 0usize;
    proof { assert(path@.skip(0) =~= path@); }
    while at < path.len()
        invariant at <= path@.len(), below(false, path@) == below(masked, path@.skip(at as int)),
        decreases path@.len() - at,
    {
        let (walk, nulls) = path[at];
        proof {
            reveal(below);
            assert(path@.skip(at as int)[0] == path@[at as int]);
            assert(path@.skip(at as int).skip(1) =~= path@.skip(at + 1));
        }
        match as_it_lies(walk, masked, nulls) { Some(below) => { masked = below; } None => { return None; } }
        at += 1;
    }
    assert(below(masked, path@.skip(at as int)) == Some(masked)) by { reveal(below); }
    Some(masked)
}

}
