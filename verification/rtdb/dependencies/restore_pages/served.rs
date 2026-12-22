//! Pair the server's page walk with the client's page verifier over one
//! recorded history, while each request observes its own floor.

#[path = "../../../../rust/crates/cell-records/src/seal_history/restore_walk.rs"]
mod restore_walk;

use crate::chain_page::{ChainPage, ClaimedEnd, Origin, RestoreChainStart, VerifiedChainEnd, chain, ends, prefix, starts};
use crate::coord::{DatabaseId, Version};
use crate::restored::{RestoredControlFields as Fields, edge, linked, linked_prefix};
use crate::walk::entries;
use restore_walk::{Next, RestoreWalk};
use vstd::prelude::*;

verus! {

/// The complete newest-first history: every restore back to birth.
spec fn recorded(h: Seq<Fields>) -> bool {
    h.len() > 0 && linked(h) && h.last().named() is None
}

proof fn step(h: Seq<Fields>, i: int)
    requires linked(h), 0 <= i, i + 1 < h.len(),
    ensures
        h[i].previous_marker == Some(h[i + 1].marker_version),
        h[i + 1].marker_version.0 < h[i].marker_version.0,
{
    assert(edge(h, i));
    assert(edge(h, i + 1));
}

/// Markers strictly decrease, so one position answers each marker.
proof fn descending(h: Seq<Fields>, i: int, j: int)
    requires linked(h), 0 <= i <= j < h.len(),
    ensures h[j].marker_version.0 <= h[i].marker_version.0, i < j ==> h[j].marker_version.0 < h[i].marker_version.0,
    decreases j - i,
{
    if i < j {
        step(h, j - 1);
        descending(h, i, j - 1);
    }
}

/// The records from i on, judged without any newer one.
proof fn middle(h: Seq<Fields>, i: int, j: int)
    requires linked(h), 0 <= i <= j <= h.len(),
    ensures linked(h.subrange(i, j)),
{
    let part = h.subrange(i, j);
    assert forall|k: int| 0 <= k < part.len() implies #[trigger] edge(part, k) by {
        assert(edge(h, i + k));
        if k > 0 { assert(edge(h, i + k - 1)); }
        assert forall|n: int| 0 <= n < k implies
            !(part[k].cap_position.0 < (#[trigger] part[n]).cap_position.0 < part[k].marker_version.0) by {
            assert(part[n] == h[i + n]);
        }
    }
}

/// The retained index. It answers by marker and holds every restore the floor keeps.
fn lookup(h: &[Fields], marker: Version, Ghost(at): Ghost<int>) -> (out: Fields)
    requires linked(h@), 0 <= at < h@.len(), h@[at].marker_version == marker,
    ensures out == h@[at],
{
    let mut i = 0;
    while h[i].marker_version.0 != marker.0
        invariant linked(h@), 0 <= i <= at < h@.len(), h@[at].marker_version == marker,
        decreases at - i,
    {
        proof { if i == at { assert(false); } }
        i += 1;
    }
    proof { descending(h@, i as int, at); }
    h[i]
}

struct Reply {
    rows: Vec<Fields>,
    end: ClaimedEnd,
}

/// The server's loop: ask the walk, read the named record, offer it back.
fn serve(h: &[Fields], marker: Version, floor: u64, max: usize, Ghost(i): Ghost<int>) -> (out: Option<Reply>)
    requires recorded(h@), 0 <= i < h@.len(), h@[i].marker_version == marker,
    ensures
        out matches Some(page) && {
            let j = i + page.rows@.len();
            &&& j <= h@.len()
            &&& page.rows@ == h@.subrange(i, j)
            &&& page.rows@.len() <= max
            &&& forall|k: int| i <= k < j ==> floor <= (#[trigger] h@[k]).marker_version.0
            &&& match page.end {
                ClaimedEnd::More(next) => page.rows@.len() == max && j < h@.len()
                    && next == h@[j].marker_version.0 && floor <= next,
                ClaimedEnd::Birth => j == h@.len(),
                ClaimedEnd::Floor(at) => at == floor && j < h@.len() && h@[j].marker_version.0 < floor,
            }
        },
{
    let mut walk = RestoreWalk::from(marker, floor, max);
    let mut rows: Vec<Fields> = Vec::new();
    proof { assert(h@.subrange(i, i) =~= Seq::empty()); }
    loop
        invariant
            recorded(h@),
            0 <= i,
            i + rows@.len() <= h@.len(),
            i < h@.len(),
            rows@ == h@.subrange(i, i + rows@.len()),
            walk.holds(rows@),
            walk.at_floor() == floor,
            walk.left() == max - rows@.len(),
            rows@.len() <= max,
            walk.named() == (if i + rows@.len() < h@.len() { Some(h@[i + rows@.len()].marker_version) } else { None }),
            forall|k: int| i <= k < i + rows@.len() ==> floor <= (#[trigger] h@[k]).marker_version.0,
        decreases h@.len() - rows@.len(),
    {
        let ghost j = i + rows@.len();
        match walk.next() {
            Next::Birth => return Some(Reply { rows, end: ClaimedEnd::Birth }),
            Next::Floor => return Some(Reply { rows, end: ClaimedEnd::Floor(floor) }),
            Next::More(next) => return Some(Reply { rows, end: ClaimedEnd::More(next.0) }),
            Next::Read(named) => {
                let fields = lookup(h, named, Ghost(j));
                proof {
                    middle(h@, i, j + 1);
                    assert(h@.subrange(i, j + 1) =~= rows@.push(fields));
                    if j + 1 < h@.len() { step(h@, j); } else { assert(edge(h@, j)); }
                }
                let Some(next) = walk.take(&fields, Ghost(rows@)) else { return None };
                walk = next;
                rows.push(fields);
            }
        }
    }
}

/// Follow the server's pages from a verified head until it claims birth or
/// a floor. Every honest page is accepted, whatever floors the requests
/// observe. The result omits only restores strictly below the last floor.
fn follow(database: DatabaseId, h: &[Fields], floors: &[u64], max: usize) -> (out: Option<(Vec<Fields>, VerifiedChainEnd)>)
    requires recorded(h@), 0 < max, h@.len() < floors@.len(),
    ensures
        out matches Some((rows, end)) && {
            &&& rows@.len() <= h@.len()
            &&& rows@ == h@.take(rows@.len() as int)
            &&& match end {
                VerifiedChainEnd::More(_) => false,
                VerifiedChainEnd::Birth => rows@ == h@,
                VerifiedChainEnd::Floor(floor) => floors@.contains(floor)
                    && forall|k: int| rows@.len() <= k < h@.len() ==> (#[trigger] h@[k]).marker_version.0 < floor,
            }
        },
{
    let head = h[0];
    let ghost origin = Origin::Head(Some(head));
    let mut start = RestoreChainStart::FromHead(Some(&head));
    let mut marker = head.marker_version;
    let mut all: Vec<Fields> = Vec::new();
    let mut request = 0;
    proof {
        assert(edge(h@, 0));
        assert(h@.take(0) =~= Seq::empty());
    }
    loop
        invariant
            recorded(h@),
            0 < max,
            h@.len() < floors@.len(),
            request <= all@.len() < h@.len(),
            head == h@[0],
            head.admitted(),
            origin == Origin::Head(Some(head)),
            all@ == h@.take(all@.len() as int),
            marker == h@[all@.len() as int].marker_version,
            start.after(origin, all@),
            start.for_database(database),
        decreases h@.len() - all@.len(),
    {
        let ghost i = all@.len() as int;
        let reply = serve(h, marker, floors[request], max, Ghost(i))?;
        let ghost j = i + reply.rows@.len();
        proof {
            linked_prefix(h@, j);
            linked_prefix(h@, i);
            assert(all@ + reply.rows@ =~= h@.take(j));
            assert(chain(origin, h@.take(j)));
            if j > 0 {
                assert(h@.take(j).last() == h@[j - 1]);
                if j < h@.len() { step(h@, j - 1); }
            }
            assert(ends(origin, h@.take(j), reply.end));
        }
        let page = ChainPage::open(database, start, Ghost(origin), Ghost(all@))?;
        let page = entries(page, &reply.rows, Ghost(origin), Ghost(all@))?;
        let (mut rows, end) = page.finish(reply.end, Ghost(origin), Ghost(all@))?;
        let ghost before = all@;
        all.append(&mut rows);
        proof { assert(all@ =~= h@.take(j)); }
        match end {
            VerifiedChainEnd::More(next) => {
                proof { next.names(origin, before + reply.rows@); }
                marker = Version(next.marker());
                start = RestoreChainStart::Continue(next);
            }
            end => {
                proof {
                    if j < h@.len() {
                        assert forall|k: int| j <= k < h@.len() implies
                            (#[trigger] h@[k]).marker_version.0 <= h@[j].marker_version.0 by {
                            descending(h@, j, k);
                        }
                    }
                }
                return Some((all, end));
            }
        }
        request += 1;
    }
}

} // verus!
