#![allow(unexpected_cfgs)]

//! Which entity ids may stand on a page, by the bounds that its leaves record.
//!
//! Several leaves can route to one page, and a leaf may record no bounds. A read opens the page for each id that the bounds
//! admit, so bounds that are too narrow hide a row. The Verus area `iid_bounds` mounts this file.

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::{algebra::cut, id::Iid};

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
    }
}
