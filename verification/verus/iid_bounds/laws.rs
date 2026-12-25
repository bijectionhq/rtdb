use crate::id::Iid;
use crate::iid_block::{selected, selection_meets};
use crate::iid_bounds::{a_branch_encloses, a_path_encloses, alike, all_paths, between, branch_ends, follows, in_path, is_path, one_path_of_each_id, page_placed, path_bounds, path_ends, records, the_ends_enclose_their_path_alone, IidPrefixRange};
use crate::partition_step::{digit, iid_digit};
use crate::lex;
use crate::page_ids::{admits, joined, selected_on, within_both};
use crate::page_walk::{IndexOps, Kind, Reached, TreeShape, index_ops, listed, reaches, selects, walk};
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

/// LAW IID-BOUNDS-9. The ids that a scan takes a file to hold, by its partition and by what it records, take in every row of
/// the file. So a scan that skips a page or a file outside of them skips no row.
fn a_file_holds_no_id_outside_its_range(part: &[u8], range: IidPrefixRange, rows: Ghost<Seq<[u8; 16]>>) -> (out: Option<(Iid, Iid)>)
    requires
        forall|r: int| 0 <= r < rows@.len() ==> records(Some(range), (#[trigger] rows@[r])@) && follows(rows@[r]@, part@),
    ensures
        out matches Some(ends) ==> forall|r: int| 0 <= r < rows@.len()
            ==> between(ends.0.0@, (#[trigger] rows@[r])@, ends.1.0@),
{
    let Some((lower, upper)) = path_bounds(part) else { return None; };
    let recorded = range.bounds();
    let ends = within_both((Iid(lower), Iid(upper)), recorded);
    proof {
        assert forall|r: int| 0 <= r < rows@.len() implies between(ends.0.0@, (#[trigger] rows@[r])@, ends.1.0@) by {
            assert(records(Some(range), rows@[r]@));
            assert(range.encloses(rows@[r]@));
            a_path_encloses(part@, rows@[r]@, lower@, upper@);
        }
    }
    Some(ends)
}

/// LAW IID-BOUNDS-6. What a read finds out about the pages of one id holds for each id between the ends of its branch, as deep
/// as the walk went: no such id has a leaf that the walk did not reach. So a row that is not on these pages is not in the file.
fn the_pages_of_an_id_are_those_of_its_branch<
    K: Fn(usize) -> Kind, F: Fn(usize) -> usize, C: Fn(usize, usize) -> Option<usize>,
    W: Fn(&Iid, &Iid) -> bool, Ch: Fn() -> Result<(), E>, Np: Fn() -> E, E,
>(
    index: IndexOps<K, F, C>, shape: Ghost<TreeShape>, root: usize,
    may_want: W, wants: Ghost<spec_fn(Seq<u8>) -> bool>, check: Ch, no_path: Np,
    id: &[u8; 16], other: Ghost<Seq<u8>>,
) -> (out: Result<(Reached, ([u8; 16], [u8; 16])), E>)
    requires
        index_ops(index, shape@), selects(may_want, wants@), check.requires(()), no_path.requires(()),
        wants@(id@), other@.len() == 16,
    ensures out matches Ok((reached, ends)) ==> between(ends.0@, id@, ends.1@)
        && (between(ends.0@, other@, ends.1@) ==> forall|leaf: usize| #[trigger] reaches(shape@, root, other@, leaf)
            ==> listed(reached.leaves@, leaf)),
{
    #[verus_spec]
    let walked = walk(index, root, may_want, check, no_path);
    match walked {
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

/// LAW IID-BOUNDS-7. A scan that is split by all paths of one length reads each id in one part and in no other one.
proof fn a_split_scan_reads_each_id_once(paths: Seq<Vec<u8>>, depth: nat, ends: Seq<(Seq<u8>, Seq<u8>)>, id: Seq<u8>)
    requires
        depth <= 64, all_paths(paths, depth), id.len() == 16, ends.len() == paths.len(),
        forall|i: int| 0 <= i < paths.len() ==> (#[trigger] ends[i]).0.len() == 16 && ends[i].1.len() == 16
            && path_ends(paths[i]@, ends[i].0, ends[i].1),
    ensures
        exists|i: int| 0 <= i < ends.len() && between((#[trigger] ends[i]).0, id, ends[i].1),
        forall|i: int, j: int| 0 <= i < ends.len() && 0 <= j < ends.len()
            && between((#[trigger] ends[i]).0, id, ends[i].1) && between((#[trigger] ends[j]).0, id, ends[j].1) ==> i == j,
{
    one_path_of_each_id(paths, depth, id);
    let own = choose|i: int| 0 <= i < paths.len() && follows(id, (#[trigger] paths[i])@);
    assert(path_ends(paths[own]@, ends[own].0, ends[own].1));
    a_path_encloses(paths[own]@, id, ends[own].0, ends[own].1);
    assert forall|i: int, j: int| 0 <= i < ends.len() && 0 <= j < ends.len()
        && between((#[trigger] ends[i]).0, id, ends[i].1) && between((#[trigger] ends[j]).0, id, ends[j].1) implies i == j by {
        the_ends_enclose_their_path_alone(paths[i]@, id, ends[i].0, ends[i].1);
        the_ends_enclose_their_path_alone(paths[j]@, id, ends[j].0, ends[j].1);
        assert(follows(id, paths[i]@) && follows(id, paths[j]@));
    }
}

/// LAW IID-BOUNDS-8. The four branches below a path share out its ids: a task that is split reads each id of its range in
/// one of its parts and in no other one.
proof fn the_branches_share_out_a_range(path: Seq<u8>, whole: (Seq<u8>, Seq<u8>), parts: Seq<(Seq<u8>, Seq<u8>)>, id: Seq<u8>)
    requires
        is_path(path), path.len() < 64, id.len() == 16, whole.0.len() == 16, whole.1.len() == 16, parts.len() == 4,
        path_ends(path, whole.0, whole.1), between(whole.0, id, whole.1),
        forall|b: u8| b < 4 ==> (#[trigger] parts[b as int]).0.len() == 16 && parts[b as int].1.len() == 16
            && path_ends(path.push(b), parts[b as int].0, parts[b as int].1),
    ensures
        exists|b: u8| b < 4 && between((#[trigger] parts[b as int]).0, id, parts[b as int].1),
        forall|b: u8, c: u8| b < 4 && c < 4 && between((#[trigger] parts[b as int]).0, id, parts[b as int].1)
            && between((#[trigger] parts[c as int]).0, id, parts[c as int].1) ==> b == c,
{
    the_ends_enclose_their_path_alone(path, id, whole.0, whole.1);
    let end = path.len() as int;
    assert(0 <= end % 4 < 4);
    let lane = end % 4;
    assert(0 <= iid_digit(id, end) < 4) by { assert(iid_digit(id, end) == digit(id[end / 4] as int, lane)); }
    let own = iid_digit(id, end) as u8;
    assert forall|b: u8| b < 4 implies #[trigger] is_path(path.push(b)) by {
        assert forall|i: int| 0 <= i < path.push(b).len() implies #[trigger] path.push(b)[i] < 4 by {
            if i < end { assert(path[i] < 4); }
        }
    }
    assert(follows(id, path.push(own))) by {
        assert forall|i: int| 0 <= i < path.push(own).len() implies #[trigger] iid_digit(id, i) == path.push(own)[i] as int by {
            if i < end { assert(iid_digit(id, i) == path[i] as int); }
        }
    }
    assert(is_path(path.push(own)));
    assert(path_ends(path.push(own), parts[own as int].0, parts[own as int].1));
    a_path_encloses(path.push(own), id, parts[own as int].0, parts[own as int].1);
    assert forall|b: u8| b < 4 && between((#[trigger] parts[b as int]).0, id, parts[b as int].1) implies b == own by {
        assert(is_path(path.push(b)));
        the_ends_enclose_their_path_alone(path.push(b), id, parts[b as int].0, parts[b as int].1);
        assert(iid_digit(id, end) == path.push(b)[end] as int);
    }
}

}
