use crate::id::Iid;
use crate::iid_block::{selected, selection_meets};
use crate::iid_bounds::{a_branch_encloses, alike, between, branch_ends, in_path, page_placed, path_bounds, records, IidPrefixRange};
use crate::lex;
use crate::page_ids::{admits, joined, selected_on};
use crate::page_walk::{listed, reaches, walk, Nodes, Reached, Selects, Walker};
use vstd::prelude::*;

verus! {

/// LAW IID-BOUNDS-1. What a file records encloses the id of every row of every page added to it. `earlier` are the rows of
/// the pages before this one.
fn a_file_records_every_row(held: Option<IidPrefixRange>, earlier: Ghost<Seq<Seq<u8>>>, page: &[[u8; 16]]) -> (out: Option<IidPrefixRange>)
    requires forall|e: int| 0 <= e < earlier@.len() ==> records(held, #[trigger] earlier@[e]),
    ensures
        forall|e: int| 0 <= e < earlier@.len() ==> records(out, #[trigger] earlier@[e]),
        forall|r: int| 0 <= r < page@.len() ==> records(out, (#[trigger] page@[r])@),
{
    let added = IidPrefixRange::of(page);
    IidPrefixRange::joined(held, added)
}

/// LAW IID-BOUNDS-2. A read of selected ids that skips a file by what it records skips no row of a selected entity.
fn a_recorded_range_hides_no_row(range: IidPrefixRange, rows: Ghost<Seq<[u8; 16]>>, probes: &[Iid])
    requires
        selected(probes@),
        forall|r: int| 0 <= r < rows@.len() ==> records(Some(range), (#[trigger] rows@[r])@),
{
    let (first, last) = range.bounds();
    if !selection_meets(probes, &first, &last) {
        proof {
            assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
                implies (#[trigger] rows@[r])@ != (#[trigger] probes@[j]).0@ by {
                assert(records(Some(range), rows@[r]@));
                assert(range.encloses(rows@[r]@));
                assert(between(first.0@, rows@[r]@, last.0@));
                assert(lex::before(probes@[j].0@, first.0@) || lex::before(last.0@, probes@[j].0@));
            }
        }
    }
}

/// LAW IID-BOUNDS-3. A read of selected ids that skips a branch, or a page, by the ends of its path skips no row of a
/// selected entity in a page below it. A page that was refused is in no file.
fn a_branch_hides_no_row(part: &[u8], branch: &[u8], path: &[u8], rows: &[[u8; 16]], probes: &[Iid])
    requires selected(probes@), branch@.len() <= path@.len(), branch@ == path@.take(branch@.len() as int),
{
    if !page_placed(part, path, rows) { return; }
    let (Some((lower, upper)), Some((first, last))) = (path_bounds(branch), path_bounds(path)) else { return; };
    let (from, to) = (Iid(lower), Iid(upper));
    if !selection_meets(probes, &from, &to) {
        proof {
            a_branch_encloses(branch@, path@, (lower@, upper@), (first@, last@));
            assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
                implies (#[trigger] rows@[r])@ != (#[trigger] probes@[j]).0@ by {
                assert(crate::iid_bounds::path_ends(path@, first@, last@));
                assert(between(first@, rows@[r]@, last@));
                lex::chained(lower@, first@, rows@[r]@);
                lex::chained(rows@[r]@, last@, upper@);
                assert(lex::before(probes@[j].0@, from.0@) || lex::before(to.0@, probes@[j].0@));
            }
        }
    }
}

/// LAW IID-BOUNDS-4. A read of one entity that skips a file by the partition in its name skips no row of the entity.
fn a_partition_hides_no_row(part: &[u8], path: &[u8], rows: &[[u8; 16]], id: &[u8; 16])
    requires part@.len() <= 64,
{
    if !page_placed(part, path, rows) { return; }
    if !in_path(id, part) {
        proof {
            assert forall|r: int| 0 <= r < rows@.len() implies (#[trigger] rows@[r])@ != id@ by {
                assert(crate::iid_bounds::follows(rows@[r]@, part@));
            }
        }
    }
}

/// LAW IID-BOUNDS-5. A read of selected ids asks a page of two leaves for every id that has a row in either. An id that it
/// passes over there has none, so its history is not read short.
fn a_page_of_two_leaves_hides_no_row(
    here: Option<(Iid, Iid)>, there: Option<(Iid, Iid)>, rows: Ghost<Seq<[u8; 16]>>, probes: &[Iid],
) -> (out: (usize, usize))
    requires
        selected(probes@),
        forall|r: int| 0 <= r < rows@.len() ==> admits(here, (#[trigger] rows@[r])@) || admits(there, rows@[r]@),
    ensures
        forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
            && (#[trigger] rows@[r])@ == (#[trigger] probes@[j]).0@ ==> out.0 <= j < out.1,
{
    let page = joined(here, there);
    let ghost bounds = page;
    let out = selected_on(probes, page);
    proof {
        assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
            && (#[trigger] rows@[r])@ == (#[trigger] probes@[j]).0@ implies out.0 <= j < out.1 by {
            assert(admits(bounds, rows@[r]@));
        }
    }
    out
}

/// LAW IID-BOUNDS-6. What a read finds out about the pages of one id holds for each id between the ends of its branch, as deep
/// as the walk went: no such id has a leaf that the walk did not reach. So a row that is not on these pages is not in the file.
fn the_pages_of_an_id_are_those_of_its_branch<N: Nodes, R: Walker<E>, E>(
    index: &N, root: usize, read: &R, id: &[u8; 16], other: Ghost<Seq<u8>>,
) -> (out: Result<(Reached, ([u8; 16], [u8; 16])), E>)
    requires read.wants(id@), other@.len() == 16,
    ensures out matches Ok((reached, ends)) ==> between(ends.0@, id@, ends.1@)
        && (between(ends.0@, other@, ends.1@) ==> forall|leaf: usize| #[trigger] reaches(*index, root, other@, leaf)
            ==> listed(reached.leaves@, leaf)),
{
    match walk(index, root, read) {
        Err(error) => Err(error),
        Ok(reached) => {
            let ends = branch_ends(id, reached.depth);
            proof {
                if between(ends.0@, other@, ends.1@) { assert(alike(id@, other@, reached.depth as int)); }
            }
            Ok((reached, ends))
        }
    }
}

}
