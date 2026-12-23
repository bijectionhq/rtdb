// What a footprint promises the reader of an answer: no change of a row in the answer goes unseen.

use crate::touch::*;
use vstd::prelude::*;

verus! {

/// The place gives entries that a part of the footprint depends on.
pub open spec fn indexed(parts: Seq<Part>) -> bool { exists|i: int| 0 <= i < parts.len() && #[trigger] parts[i] == Part::Entries(true) }

/// The answer draws on the row. A registry names the places of its answer, and each of them has a part that holds it.
/// A page that ends early `reached` only the rows up to its end.
pub open spec fn draws(parts: Seq<Part>, asked: Asked, reached: bool) -> bool {
    if by_registry(parts) { asked.timed && (named(parts) || indexed(parts)) } else { asked.selected && reached }
}

/// How a read makes its footprint. A selection of named places alone has a dependency at every place where it reached a row, named
/// rows come from a registry alone, and an answer from rows alone has no end.
/// For an ordered page the first is `a_row_outside_the_footprint_comes_after_the_page` of the area `ordered_selection`.
pub open spec fn made_by_read(parts: Seq<Part>, asked: Asked, reached: bool) -> bool {
    &&& !by_registry(parts) && asked.selected && reached && !asked.grows ==> !uncovered(parts)
    &&& named(parts) ==> by_registry(parts)
    &&& parts.len() == 0 ==> reached
}

/// Every index part of the footprint depends on the place, so the signed entries of a commit show it a change there.
pub open spec fn judged_by_entries(parts: Seq<Part>) -> bool {
    if by_registry(parts) { indexed(parts) } else { parts.len() > 0 && !uncovered(parts) }
}

/// The answer over a set of rows, each with what the footprint and the selection say of it.
pub open spec fn answer(rows: Set<(Seq<Part>, Asked, bool, int)>) -> Set<(Seq<Part>, Asked, bool, int)> {
    rows.filter(|row: (Seq<Part>, Asked, bool, int)| draws(row.0, row.1, row.2))
}

/// A row that the answer draws on touches it, or the entries of the commit are judged.
pub fn a_drawn_row_is_seen(parts: &[Part], asked: Asked, Ghost(reached): Ghost<bool>)
    requires made_by_read(parts@, asked, reached), draws(parts@, asked, reached),
{
    let out = touches(parts, asked);
    assert(out || judged_by_entries(parts@));
}

/// Where a change of a row touches nothing and no entry is judged, the answer is the same with the row and without it.
pub fn an_unseen_change_alters_no_answer(
    parts: &[Part], asked: Asked, Ghost(reached): Ghost<bool>, Ghost(rows): Ghost<Set<(Seq<Part>, Asked, bool, int)>>, Ghost(id): Ghost<int>,
)
    requires made_by_read(parts@, asked, reached), !judged_by_entries(parts@),
{
    let out = touches(parts, asked);
    proof {
        if !out {
            let row = (parts@, asked, reached, id);
            assert(!draws(parts@, asked, reached));
            assert(answer(rows.insert(row)) =~= answer(rows));
            assert(answer(rows.remove(row)) =~= answer(rows));
        }
    }
    assert(!out ==> answer(rows.insert((parts@, asked, reached, id))) == answer(rows)
        && answer(rows.remove((parts@, asked, reached, id))) == answer(rows));
}

/// A row that the answer cannot hold never touches it, so no reader starts again for it. One case is left out: a row of a new
/// place that comes after the end of a page over families or over every place can start its reader again.
pub fn a_foreign_row_touches_nothing(parts: &[Part], asked: Asked, Ghost(reached): Ghost<bool>)
    requires made_by_read(parts@, asked, reached), !draws(parts@, asked, reached), asked.grows ==> reached,
{
    let out = touches(parts, asked);
    assert(!out);
}

}
