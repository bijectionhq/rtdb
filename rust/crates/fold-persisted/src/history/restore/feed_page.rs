//! What one page of a change feed reads past the restores of its database.
//!
//! A cursor at the cap of a restore reads on after its marker, and a page ends at the next cap. So no page holds a version
//! that a restore undid ([`reads_nothing_undone`]).

#![allow(unexpected_cfgs)]

use rtdb_history::basis::RestoreLink;
#[cfg(verus_keep_ghost)]
use rtdb_history::basis::UndoneSpan;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{chain::Named, lookup::{Asked, newest}};
#[cfg(verus_keep_ghost)]
use super::{chain::{accepts, legal, links, named_seq, projects, total_named, total_named_projects}, lookup::{chosen, spans, unpicked}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::interval::{clear, covers};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use rtdb_history::basis::{clear, covers};

/// A page of a cursor that no restore undid.
#[derive(Clone, Copy)]
pub(super) struct Page {
    /// The restore that has the cursor as its cap. The page reads on after its marker.
    pub restored: Option<RestoreLink>,
    /// The last version of the page.
    pub through: u64,
    /// The restore whose cap ends the page.
    pub stop: Option<RestoreLink>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Of the restores from `lo` on, none has its cap in `[from, below)`.
pub(super) open spec fn none_from(history: Seq<UndoneSpan>, from: u64, below: u64, lo: int) -> bool {
    forall|j: int| lo <= j < history.len() ==> !(from <= (#[trigger] history[j]).cap < below)
}

/// Of the restores from `lo` on, `i` has the lowest cap in `[from, below)`, and is the newest with that cap.
pub(super) open spec fn nearest(history: Seq<UndoneSpan>, from: u64, below: u64, lo: int, i: int) -> bool {
    &&& lo <= i < history.len()
    &&& from <= history[i].cap < below
    &&& forall|j: int| lo <= j < history.len() && from <= (#[trigger] history[j]).cap ==> {
        &&& history[i].cap <= history[j].cap
        &&& i < j ==> history[i].cap < history[j].cap
    }
}

pub(super) open spec fn found(rows: Seq<Named>, from: u64, below: u64, lo: int, best: Option<RestoreLink>) -> bool {
    match best {
        None => none_from(spans(rows), from, below, lo),
        Some(link) => exists|i: int| #[trigger] nearest(spans(rows), from, below, lo, i) && rows[i].1 == link,
    }
}

pub(super) open spec fn in_reach(from: u64, below: u64, best: Option<RestoreLink>, cap: u64) -> bool {
    from <= cap < match best { Some(link) => link.cap.0, None => below }
}

/// The version that the page reads on after.
pub(super) open spec fn start(after: u64, restored: Option<RestoreLink>) -> u64 {
    match restored { Some(link) => link.marker.0, None => after }
}

/// The lowest cap that ends the page.
pub(super) open spec fn first_cap(after: u64, upper: u64, restored: Option<RestoreLink>) -> u64 {
    match restored {
        Some(link) => link.marker.0,
        None => if after < upper { (after + 1) as u64 } else { upper },
    }
}

proof fn one_more(rows: Seq<Named>, from: u64, below: u64, p: int, best: Option<RestoreLink>)
    requires 0 <= p < rows.len(), found(rows, from, below, p + 1, best),
    ensures found(rows, from, below, p, if in_reach(from, below, best, rows[p].1.cap.0) { Some(rows[p].1) } else { best }),
{
    let all = spans(rows);
    assert(all[p].cap == rows[p].1.cap.0);
    if let Some(link) = best {
        let i = choose|i: int| #[trigger] nearest(all, from, below, p + 1, i) && rows[i].1 == link;
        assert(all[i].cap == link.cap.0);
        if in_reach(from, below, best, all[p].cap) {
            assert(nearest(all, from, below, p, p));
        } else {
            assert(nearest(all, from, below, p, i));
        }
    } else if in_reach(from, below, best, all[p].cap) {
        assert(nearest(all, from, below, p, p));
    }
}

/// The newest that is asked for, where there is one.
proof fn last_picked(history: Seq<UndoneSpan>, asked: Asked, end: int) -> (i: int)
    requires 0 <= end <= history.len(), unpicked(history, asked, end), !unpicked(history, asked, 0),
    ensures chosen(history, asked, i),
    decreases end,
{
    if asked.picks(history[end - 1]) {
        end - 1
    } else {
        assert(unpicked(history, asked, end - 1));
        last_picked(history, asked, end - 1)
    }
}

/// A later restore of a chain has the later marker, and its cap survived the earlier one.
proof fn in_order(rows: Seq<Named>, i: int, j: int)
    requires legal(rows), 0 <= i < j < rows.len(),
    ensures
        rows[i].1.marker.0 < rows[j].1.marker.0,
        !(rows[i].1.cap.0 < rows[j].1.cap.0 < rows[i].1.marker.0),
    decreases j - i,
{
    reveal(legal);
    let before = links(rows.take(j));
    assert(accepts(before, rows[j].0, rows[j].1));
    assert(before[i] == rows[i].1);
    assert(before.last() == rows[j - 1].1);
    if i < j - 1 { in_order(rows, i, j - 1); }
}

/// No restore of a chain undid a version of the page.
pub(super) proof fn reads_nothing_undone(
    rows: Seq<Named>, after: u64, upper: u64, restored: Option<RestoreLink>, stop: Option<RestoreLink>, version: u64,
)
    requires
        legal(rows),
        unpicked(spans(rows), Asked::Undone(after), 0),
        restored is None ==> unpicked(spans(rows), Asked::RestoredTo(after), 0),
        restored matches Some(link) ==>
            exists|k: int| #[trigger] chosen(spans(rows), Asked::RestoredTo(after), k) && rows[k].1 == link,
        found(rows, first_cap(after, upper, restored), upper, 0, stop),
        start(after, restored) < version <= match stop { Some(link) => link.cap.0, None => upper },
    ensures clear(spans(rows), version, 0),
{
    let all = spans(rows);
    let from = first_cap(after, upper, restored);
    if let Some(link) = stop {
        let n = choose|n: int| #[trigger] nearest(all, from, upper, 0, n) && rows[n].1 == link;
        assert(all[n].cap == link.cap.0);
    }
    assert forall|i: int| 0 <= i < all.len() implies !covers(#[trigger] all[i], version) by {
        if covers(all[i], version) {
            assert(all[i].cap == rows[i].1.cap.0 && all[i].marker == rows[i].1.marker.0);
            assert(!Asked::Undone(after).picks(all[i]));
            if all[i].cap < from {
                if let Some(link) = restored {
                    let k = choose|k: int| #[trigger] chosen(all, Asked::RestoredTo(after), k) && rows[k].1 == link;
                    assert(all[k].cap == link.cap.0 && all[k].marker == link.marker.0);
                    if i < k {
                        in_order(rows, i, k);
                    } else if k < i {
                        in_order(rows, k, i);
                        assert(!Asked::RestoredTo(after).picks(all[i]));
                    }
                } else {
                    assert(!Asked::RestoredTo(after).picks(all[i]));
                }
            }
        }
    }
}

}

/// The restore with the lowest cap in `[from, below)`, the newest of equals, once `records` join those behind `best`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        projects(records@, project, rows@),
        0 <= at@, at@ + rows@.len() <= all@.len(),
        forall|k: int| 0 <= k < rows@.len() ==> #[trigger] rows@[k] == all@[at@ + k],
        found(all@, from, below, at@ + rows@.len(), best),
    ensures found(all@, from, below, at@, out),
))]
fn lowest<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: &'a [E], project: Project, from: u64, below: u64, best: Option<RestoreLink>,
    #[cfg(verus_keep_ghost)] rows: Ghost<Seq<Named>>,
    #[cfg(verus_keep_ghost)] all: Ghost<Seq<Named>>,
    #[cfg(verus_keep_ghost)] at: Ghost<int>,
) -> Option<RestoreLink> {
    let mut best = best;
    let mut i = records.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= records@.len(),
            projects(records@, project, rows@),
            0 <= at@, at@ + rows@.len() <= all@.len(),
            forall|k: int| 0 <= k < rows@.len() ==> #[trigger] rows@[k] == all@[at@ + k],
            found(all@, from, below, at@ + i, best),
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        let link = project(&records[i]).1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rows@[i as int].1 == link);
            one_more(all@, from, below, at@ + i, best);
        }
        let end = match best { Some(best) => best.cap.0, None => below };
        if from <= link.cap.0 && link.cap.0 < end { best = Some(link); }
    }
    best
}

/// The page after `after`, below `upper`. It stays at a cursor whose restore has its marker past `upper`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_named(compact@, older), total_named(full@, recent),
    ensures
        out.restored is None <==> unpicked(spans(named_seq(compact@, older) + named_seq(full@, recent)), Asked::RestoredTo(after), 0),
        forall|i: int| #[trigger] chosen(spans(named_seq(compact@, older) + named_seq(full@, recent)), Asked::RestoredTo(after), i)
            ==> out.restored == Some((named_seq(compact@, older) + named_seq(full@, recent))[i].1),
        out.through == after || out.through <= upper,
        out.restored matches Some(link) ==> out.through == after || link.marker.0 <= out.through,
        out.restored is None && after < upper ==> after < out.through,
        out.stop matches Some(link) ==> out.through == link.cap.0,
        out.stop is Some || upper >= start(after, out.restored) ==>
            found(named_seq(compact@, older) + named_seq(full@, recent), first_cap(after, upper, out.restored), upper, 0, out.stop),
        legal(named_seq(compact@, older) + named_seq(full@, recent))
            && unpicked(spans(named_seq(compact@, older) + named_seq(full@, recent)), Asked::Undone(after), 0) ==>
            forall|version: u64| start(after, out.restored) < version <= out.through ==>
                #[trigger] clear(spans(named_seq(compact@, older) + named_seq(full@, recent)), version, 0),
))]
pub(super) fn page<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named + Copy, Recent: Fn(&'b B) -> Named + Copy>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent, after: u64, upper: u64,
) -> Page {
    #[cfg(verus_keep_ghost)]
    let first: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(compact@, older)));
    #[cfg(verus_keep_ghost)]
    let last: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(full@, recent)));
    #[cfg(verus_keep_ghost)]
    proof! {
        total_named_projects(compact@, older);
        total_named_projects(full@, recent);
    }
    let restored = newest(compact, full, older, recent, Asked::RestoredTo(after));
    #[cfg(verus_keep_ghost)]
    let rows: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(first@ + last@));
    #[cfg(verus_keep_ghost)]
    proof! {
        if restored is Some {
            let k = last_picked(spans(rows@), Asked::RestoredTo(after), rows@.len() as int);
            assert(chosen(spans(rows@), Asked::RestoredTo(after), k));
            assert(rows@[k].1 == restored.unwrap());
            assert(spans(rows@)[k].cap == after && after < spans(rows@)[k].marker);
        }
    }
    let from = match restored {
        Some(link) => {
            if upper < link.marker.0 { return Page { restored, through: after, stop: None }; }
            link.marker.0
        }
        None => if after < upper { after + 1 } else { upper },
    };
    let best = lowest(
        full, recent, from, upper, None,
        #[cfg(verus_keep_ghost)] last,
        #[cfg(verus_keep_ghost)] rows,
        #[cfg(verus_keep_ghost)] verus_exec_expr!(Ghost(first@.len() as int)),
    );
    let stop = lowest(
        compact, older, from, upper, best,
        #[cfg(verus_keep_ghost)] first,
        #[cfg(verus_keep_ghost)] rows,
        #[cfg(verus_keep_ghost)] verus_exec_expr!(Ghost(0int)),
    );
    let through = match stop { Some(link) => link.cap.0, None => upper };
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(link) = stop {
            let n = choose|n: int| #[trigger] nearest(spans(rows@), from, upper, 0, n) && rows@[n].1 == link;
            assert(spans(rows@)[n].cap == link.cap.0);
        }
        if legal(rows@) && unpicked(spans(rows@), Asked::Undone(after), 0) {
            assert forall|version: u64| start(after, restored) < version <= through implies
                #[trigger] clear(spans(rows@), version, 0) by {
                reads_nothing_undone(rows@, after, upper, restored, stop, version);
            }
        }
    }
    Page { restored, through, stop }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Version;

    fn link(cap: u64, marker: u64) -> RestoreLink {
        RestoreLink { cap: Version(cap), cap_time: None, marker: Version(marker), marker_commit: None }
    }

    const NAMED: fn(&RestoreLink) -> Named = |link| (None, *link);

    #[test]
    fn a_page_reads_no_version_that_a_restore_of_its_chain_undid() {
        let chain = [link(2, 5), link(1, 7), link(7, 9), link(9, 12), link(12, 14), link(12, 16)];
        let undone = |version: u64| chain.iter().any(|link| link.span().contains(version));
        for whole in 0..=chain.len() {
            let (compact, full) = chain.split_at(whole);
            for after in (0..20).filter(|&after| !undone(after)) {
                for upper in 0..20 {
                    let page = page(compact, full, NAMED, NAMED, after, upper);
                    let start = page.restored.map_or(after, |link| link.marker.0);
                    assert!((start + 1..=page.through).all(|version| !undone(version)), "({after}, {upper})");
                    assert!(after >= upper || page.restored.is_some() || after < page.through, "({after}, {upper})");
                    assert_eq!(page.restored.map(|link| link.cap.0), page.restored.map(|_| after));
                }
            }
        }
    }

    #[test]
    fn a_page_ends_at_the_nearest_cap_and_names_its_newest_restore() {
        let chain = [link(3, 5), link(3, 8), link(10, 12)];
        let page = |after, upper| {
            let page = page(&chain[..1], &chain[1..], NAMED, NAMED, after, upper);
            (page.restored.map(|link| link.marker.0), page.through, page.stop.map(|link| link.marker.0))
        };
        assert_eq!(page(1, 20), (None, 3, Some(8)));
        assert_eq!(page(3, 20), (Some(8), 10, Some(12)));
        assert_eq!(page(3, 7), (Some(8), 3, None));
        assert_eq!(page(8, 10), (None, 10, None));
        assert_eq!(page(12, 20), (None, 20, None));
        assert_eq!(page(20, 12), (None, 12, None));
    }
}
