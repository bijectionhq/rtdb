#![allow(unexpected_cfgs)]

//! Which entity ids may stand on a page, by the bounds that its leaves record.
//!
//! Several leaves can route to one page, and a leaf may record no bounds. A read opens the page for each id that the bounds
//! admit, so bounds that are too narrow hide a row. The Verus area `iid_bounds` mounts this file.

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_storage_encoding::{algebra::cut, id::Iid};

#[cfg(verus_keep_ghost)]
use crate::{iid_block::selected, iid_bounds::between};
use crate::iid_native;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A row of `id` may stand on a page of `bounds`. Without bounds any row may.
pub open spec fn admits(bounds: Option<(Iid, Iid)>, id: Seq<u8>) -> bool {
    match bounds { Some(ends) => between(ends.0.0@, id, ends.1.0@), None => true }
}

}

/// The id that these bytes are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(id) ==> id.0@ == bytes@,
    out is None ==> bytes@.len() != 16,
))]
fn id_of(bytes: &[u8]) -> Option<Iid> {
    if bytes.len() != 16 { return None; }
    let mut id = [0u8; 16];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16, bytes@.len() == 16,
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == bytes@[i],
        decreases 16 - at,
    ))]
    while at < 16 {
        id[at] = bytes[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= bytes@); }
    Some(Iid(id))
}

/// The bounds that a page's column of row ids records, as ids. Bounds that are no ids say nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(ends) ==> recorded is Some && ends.0.0@ == (recorded->0).0@ && ends.1.0@ == (recorded->0).1@,
))]
pub fn of_column(recorded: Option<(&[u8], &[u8])>) -> Option<(Iid, Iid)> {
    match recorded {
        Some((least, most)) => match (id_of(least), id_of(most)) {
            (Some(least), Some(most)) => Some((least, most)),
            _ => None,
        },
        None => None,
    }
}

/// Whether a row of `id` may stand on a page of `bounds`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits(bounds, id.0@)))]
pub fn may_stand(bounds: Option<(Iid, Iid)>, id: &Iid) -> bool {
    match bounds {
        Some((first, last)) => !iid_native::before(&id.0, &first.0) && !iid_native::before(&last.0, &id.0),
        None => true,
    }
}

/// The bounds of a page to which both leaves route. What one leaf does not record, the page does not know.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|id: Seq<u8>| admits(here, id) || admits(there, id) ==> #[trigger] admits(out, id),
))]
pub fn joined(here: Option<(Iid, Iid)>, there: Option<(Iid, Iid)>) -> Option<(Iid, Iid)> {
    let (Some((first, last)), Some((other_first, other_last))) = (here, there) else { return None; };
    let lowest = if iid_native::before(&other_first.0, &first.0) { other_first.0 } else { first.0 };
    let highest = if iid_native::before(&last.0, &other_last.0) { other_last.0 } else { last.0 };
    let out = Some((Iid(lowest), Iid(highest)));
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(first.0@, other_first.0@);
        lex::order(last.0@, other_last.0@);
        lex::order(lowest@, lowest@);
        lex::order(highest@, highest@);
        assert forall|id: Seq<u8>| admits(here, id) || admits(there, id) implies #[trigger] admits(out, id) by {
            if admits(here, id) {
                lex::chained(lowest@, first.0@, id);
                lex::chained(id, last.0@, highest@);
            } else {
                lex::chained(lowest@, other_first.0@, id);
                lex::chained(id, other_last.0@, highest@);
            }
        }
    }
    out
}

/// The bounds of the ids that lie within both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|id: Seq<u8>| #[trigger] between(out.0.0@, id, out.1.0@)
        == (between(here.0.0@, id, here.1.0@) && between(there.0.0@, id, there.1.0@)),
))]
pub fn within_both(here: (Iid, Iid), there: (Iid, Iid)) -> (Iid, Iid) {
    let first = if iid_native::before(&here.0.0, &there.0.0) { there.0.0 } else { here.0.0 };
    let last = if iid_native::before(&there.1.0, &here.1.0) { there.1.0 } else { here.1.0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(here.0.0@, there.0.0@);
        lex::order(here.1.0@, there.1.0@);
        lex::order(first@, first@);
        lex::order(last@, last@);
        assert forall|id: Seq<u8>| #[trigger] between(first@, id, last@)
            == (between(here.0.0@, id, here.1.0@) && between(there.0.0@, id, there.1.0@)) by {
            if between(first@, id, last@) {
                lex::chained(here.0.0@, first@, id);
                lex::chained(there.0.0@, first@, id);
                lex::chained(id, last@, here.1.0@);
                lex::chained(id, last@, there.1.0@);
            }
        }
    }
    (Iid(first), Iid(last))
}

/// The place of `id` among the selected ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires selected(targets@),
    ensures match out {
        Some(at) => at < targets@.len() && targets@[at as int].0@ == id.0@,
        None => forall|i: int| 0 <= i < targets@.len() ==> (#[trigger] targets@[i]).0@ != id.0@,
    },
))]
fn place_of(targets: &[Iid], id: &Iid) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < targets@.len() && lex::before(#[trigger] targets@[j].0@, id.0@)
            implies lex::before(#[trigger] targets@[i].0@, id.0@) by {
            lex::trails(targets@[i].0@, targets@[j].0@, id.0@);
        }
    }
    let below = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(item.0@, id.0@)))]
        |item: &Iid| -> bool { iid_native::before(&item.0, &id.0) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: Iid| lex::before(item.0@, id.0@)) }
    let at = cut::partition_point(targets, below);
    let found = at < targets.len() && !iid_native::before(&id.0, &targets[at].0);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found {
            lex::order(targets@[at as int].0@, id.0@);
        } else {
            assert forall|i: int| 0 <= i < targets@.len() implies (#[trigger] targets@[i]).0@ != id.0@ by {
                lex::order(targets@[i].0@, id.0@);
                if at <= i { assert(!lex::before(targets@[i].0@, targets@[at as int].0@)); }
            }
        }
    }
    if found { Some(at) } else { None }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn gives(found: Seq<(usize, usize)>, row: int) -> bool {
    exists|k: int| 0 <= k < found.len() && (#[trigger] found[k]).1 == row
}

/// `found` pairs each of the first `rows` rows of a page that has a selected id with that id's place, once and in the order of
/// the rows, and holds nothing else.
pub open spec fn matched(page: Seq<Seq<u8>>, targets: Seq<Iid>, rows: int, found: Seq<(usize, usize)>) -> bool {
    &&& forall|k: int| 0 <= k < found.len() ==> (#[trigger] found[k]).0 < targets.len() && found[k].1 < rows
        && targets[found[k].0 as int].0@ == page[found[k].1 as int]
    &&& forall|j: int, k: int| 0 <= j < k < found.len() ==> (#[trigger] found[j]).1 < (#[trigger] found[k]).1
    &&& forall|row: int, t: int| 0 <= row < rows && 0 <= t < targets.len() && (#[trigger] targets[t]).0@ == #[trigger] page[row]
        ==> gives(found, row)
}

pub open spec fn reads_ids<E, F: Fn(usize) -> Result<Iid, E>>(rows: usize, id_at: F, page: Seq<Seq<u8>>) -> bool {
    &&& page.len() == rows
    &&& forall|row: usize, id: Result<Iid, E>| row < rows && #[trigger] call_ensures(id_at, (row,), id) && id is Ok
        ==> (id->Ok_0).0@ == page[row as int]
}

}

/// The rows of a page that have one of the selected ids, each with the place of its id among them. The rows can stand in any
/// order. `id_at` reads the id of a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        selected(targets@),
        forall|row: usize| row < rows ==> #[trigger] call_requires(id_at, (row,)),
    ensures out matches Ok(found) ==> forall|page: Seq<Seq<u8>>| #[trigger] reads_ids(rows, id_at, page) ==>
        matched(page, targets@, rows as int, found@),
))]
pub fn matching_rows<E, F: Fn(usize) -> Result<Iid, E>>(rows: usize, id_at: F, targets: &[Iid]) -> Result<Vec<(usize, usize)>, E> {
    let mut found: Vec<(usize, usize)> = Vec::new();
    let mut row = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= rows, selected(targets@),
            forall|r: usize| r < rows ==> #[trigger] call_requires(id_at, (r,)),
            forall|page: Seq<Seq<u8>>| #[trigger] reads_ids(rows, id_at, page) ==> matched(page, targets@, row as int, found@),
        decreases rows - row,
    ))]
    while row < rows {
        let id = match id_at(row) { Ok(id) => id, Err(error) => return Err(error) };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = found@; }
        if let Some(at) = place_of(targets, &id) { found.push((at, row)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|page: Seq<Seq<u8>>| #[trigger] reads_ids(rows, id_at, page) implies matched(page, targets@, row + 1, found@) by {
                assert(id.0@ == page[row as int]);
                assert forall|seen: int, t: int| 0 <= seen < row + 1 && 0 <= t < targets@.len()
                    && (#[trigger] targets@[t]).0@ == #[trigger] page[seen] implies gives(found@, seen) by {
                    if seen < row {
                        assert(gives(before, seen));
                        let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).1 == seen;
                        assert(found@[k] == before[k]);
                    } else {
                        assert(found@[before.len() as int].1 == row);
                    }
                }
            }
        }
        row += 1;
    }
    Ok(found)
}

/// Which of the selected ids may stand on a page of `bounds`: those from the first place up to the second, or none where
/// the first is not below the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires selected(probes@),
    ensures
        out.0 <= probes@.len(), out.1 <= probes@.len(),
        forall|i: int| 0 <= i < probes@.len() ==> (out.0 <= i < out.1) == admits(bounds, (#[trigger] probes@[i]).0@),
))]
pub fn selected_on(probes: &[Iid], bounds: Option<(Iid, Iid)>) -> (usize, usize) {
    let Some((first, last)) = bounds else { return (0, probes.len()); };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < probes@.len() && lex::before(#[trigger] probes@[j].0@, first.0@)
            implies lex::before(#[trigger] probes@[i].0@, first.0@) by {
            lex::trails(probes@[i].0@, probes@[j].0@, first.0@);
        }
        assert forall|i: int, j: int| 0 <= i < j < probes@.len() && !lex::before(last.0@, #[trigger] probes@[j].0@)
            implies !lex::before(last.0@, #[trigger] probes@[i].0@) by {
            lex::chained(probes@[i].0@, probes@[j].0@, last.0@);
        }
    }
    let below = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(item.0@, first.0@)))]
        |item: &Iid| -> bool { iid_native::before(&item.0, &first.0) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: Iid| lex::before(item.0@, first.0@)) }
    let start = cut::partition_point(probes, below);
    let within = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == !lex::before(last.0@, item.0@)))]
        |item: &Iid| -> bool { !iid_native::before(&last.0, &item.0) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: Iid| !lex::before(last.0@, item.0@)) }
    let end = cut::partition_point(probes, within);
    (start, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_asked_for_exactly_the_ids_within_its_bounds() {
        let id = |n: u8| Iid([n; 16]);
        let probes = [id(2), id(4), id(4), id(7)];
        for first in 0..9 {
            for last in 0..9 {
                let bounds = Some((id(first), id(last)));
                let (start, end) = selected_on(&probes, bounds);
                for (at, probe) in probes.iter().enumerate() {
                    let inside = first <= probe.0[0] && probe.0[0] <= last;
                    assert_eq!(start <= at && at < end, inside, "{first} {last} {at}");
                    assert_eq!(may_stand(bounds, probe), inside);
                }
            }
        }
        assert_eq!(selected_on(&probes, None), (0, 4));
        assert_eq!(joined(Some((id(3), id(5))), Some((id(1), id(4)))), Some((id(1), id(5))));
        assert_eq!(joined(Some((id(3), id(5))), None), None);
        assert!(may_stand(None, &id(9)));
        let page = [id(7), id(1), id(4), id(7), id(9)];
        assert_eq!(matching_rows(page.len(), |row| Ok::<_, ()>(page[row]), &[id(2), id(4), id(7)]), Ok(vec![(2, 0), (1, 2), (2, 3)]));
    }
}
