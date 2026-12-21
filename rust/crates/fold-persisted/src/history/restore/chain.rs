//! Validate reopened restores in their original order. A restore may
//! rewind over whole earlier intervals. Only their outermost intervals
//! can affect the next admission. The newest link remains on top even
//! when its own interval contains no versions.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::RestoreLink;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn prior(rows: Seq<RestoreLink>) -> Option<RestoreLink> {
    if rows.len() == 0 { None } else { Some(rows.last()) }
}

pub open spec fn available(rows: Seq<RestoreLink>, p: u64) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> !((#[trigger] rows[i]).cap.0 < p < rows[i].marker.0)
}

pub open spec fn ordered(stack: Seq<RestoreLink>) -> bool {
    &&& forall|i: int| 0 <= i < stack.len() ==> (#[trigger] stack[i]).cap.0 < stack[i].marker.0
    &&& forall|i: int, j: int| 0 <= i < j < stack.len()
        ==> (#[trigger] stack[i]).marker.0 <= (#[trigger] stack[j]).cap.0
}

pub open spec fn accepts(stack: Seq<RestoreLink>, name: Option<u64>, next: RestoreLink) -> bool {
    RestoreLink::successor(prior(stack), name, next) && available(stack, next.cap.0)
}

proof fn subsumed(stack: Seq<RestoreLink>, keep: int, next: RestoreLink)
    requires
        ordered(stack),
        0 <= keep <= stack.len(),
        stack.len() > 0 ==> stack.last().marker.0 < next.marker.0,
        forall|i: int| 0 <= i < keep ==> (#[trigger] stack[i]).marker.0 <= next.cap.0,
        forall|i: int| keep <= i < stack.len() ==> next.cap.0 <= (#[trigger] stack[i]).cap.0,
        next.cap.0 < next.marker.0,
    ensures
        ordered(stack.take(keep).push(next)),
        available(stack, next.cap.0),
        forall|p: u64| #[trigger] available(stack.take(keep).push(next), p)
            == (available(stack, p) && !(next.cap.0 < p < next.marker.0)),
{
    let out = stack.take(keep).push(next);
    assert forall|i: int| 0 <= i < out.len() implies (#[trigger] out[i]).cap.0 < out[i].marker.0 by {
        if i < keep { assert(out[i] == stack[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < out.len()
        implies (#[trigger] out[i]).marker.0 <= (#[trigger] out[j]).cap.0 by {
        assert(out[i] == stack[i]);
        if j < keep { assert(out[j] == stack[j]); }
    }
    assert forall|p: u64| #[trigger] available(out, p)
        == (available(stack, p) && !(next.cap.0 < p < next.marker.0)) by {
        if available(out, p) {
            assert(out[keep] == next);
            assert forall|i: int| 0 <= i < stack.len()
                implies !((#[trigger] stack[i]).cap.0 < p < stack[i].marker.0) by {
                if i < keep {
                    assert(out[i] == stack[i]);
                } else {
                    assert(stack[stack.len() - 1] == stack.last());
                    assert(stack[i].marker.0 <= stack.last().marker.0);
                }
            }
        } else if available(stack, p) {
            let i = choose|i: int| 0 <= i < out.len() && (#[trigger] out[i]).cap.0 < p < out[i].marker.0;
            if i < keep { assert(out[i] == stack[i]); }
        }
    }
}

} // verus!

/// A failed extension leaves the prefix intact. A successful one pushes
/// exactly one link and removes only those subsumed by the new restore.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    requires ordered(old(stack)@),
    ensures
        ok == accepts(old(stack)@, name, next),
        !ok ==> final(stack)@ == old(stack)@,
        ok ==> ordered(final(stack)@) && prior(final(stack)@) == Some(next),
        ok ==> final(stack)@.len() <= old(stack)@.len() + 1,
        ok ==> forall|p: u64| #[trigger] available(final(stack)@, p)
            == (available(old(stack)@, p) && !(next.cap.0 < p < next.marker.0)),
))]
fn extend(stack: &mut Vec<RestoreLink>, name: Option<u64>, next: RestoreLink) -> bool {
    if !next.follows(stack.last().copied(), name) { return false; }
    let mut keep = stack.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ordered(stack@),
            stack@ == old(stack)@,
            RestoreLink::successor(prior(stack@), name, next),
            keep <= stack@.len(),
            forall|i: int| keep <= i < stack@.len() ==> next.cap.0 <= (#[trigger] stack@[i]).cap.0,
        ensures keep == 0 || stack@[keep - 1].marker.0 <= next.cap.0,
        decreases keep,
    ))]
    while keep > 0 {
        let older = stack[keep - 1];
        if older.marker.0 <= next.cap.0 { break; }
        if older.cap.0 < next.cap.0 { return false; }
        keep -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < keep implies (#[trigger] stack@[i]).marker.0 <= next.cap.0 by {
            assert(stack@[keep - 1].marker.0 <= next.cap.0);
        }
        subsumed(stack@, keep as int, next);
    }
    stack.truncate(keep);
    stack.push(next);
    true
}

/// The newest restores a fold keeps whole, including their fork and root.
/// An older record contributes its named link to exactly the same scan.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_RESTORES: usize = 64;

pub(super) type Named = (Option<u64>, RestoreLink);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn links(history: Seq<Named>) -> Seq<RestoreLink> {
    history.map_values(|e: Named| e.1)
}

/// At every insertion, use the whole prefix in its original order, as
/// the live writer does. No stack, eviction boundary or nesting premise.
#[verifier::opaque]
pub(super) open spec fn legal(history: Seq<Named>) -> bool {
    forall|i: int| 0 <= i < history.len() ==>
        accepts(links(history.take(i)), (#[trigger] history[i]).0, history[i].1)
}

pub(super) open spec fn represents(stack: Seq<RestoreLink>, history: Seq<Named>) -> bool {
    &&& ordered(stack)
    &&& stack.len() <= history.len()
    &&& prior(stack) == prior(links(history))
    &&& forall|p: u64| #[trigger] available(stack, p) == available(links(history), p)
}

pub(super) open spec fn projects<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project, history: Seq<Named>,
) -> bool {
    &&& records.len() == history.len()
    &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(project, (&records[i],))
    &&& forall|i: int, reply: Named| 0 <= i < records.len()
        && #[trigger] call_ensures(project, (&records[i],), reply) ==> reply == history[i]
}

proof fn prefix(history: Seq<Named>, n: int)
    requires legal(history), 0 <= n <= history.len(),
    ensures legal(history.take(n)),
{
    reveal(legal);
    let part = history.take(n);
    assert forall|i: int| 0 <= i < part.len() implies
        accepts(links(part.take(i)), (#[trigger] part[i]).0, part[i].1) by {
        assert(part.take(i) =~= history.take(i));
        assert(part[i] == history[i]);
    }
}

proof fn advance(
    before: Seq<RestoreLink>, history: Seq<Named>, pair: Named, after: Seq<RestoreLink>, ok: bool,
)
    requires
        legal(history), represents(before, history),
        ok == accepts(before, pair.0, pair.1),
        ok ==> ordered(after) && prior(after) == Some(pair.1),
        ok ==> after.len() <= before.len() + 1,
        ok ==> forall|p: u64| #[trigger] available(after, p)
            == (available(before, p) && !(pair.1.cap.0 < p < pair.1.marker.0)),
    ensures
        ok == legal(history.push(pair)),
        ok ==> represents(after, history.push(pair)),
{
    reveal(legal);
    let extended = history.push(pair);
    assert(accepts(before, pair.0, pair.1) == accepts(links(history), pair.0, pair.1));
    assert(extended.take(history.len() as int) =~= history);
    if ok {
        assert forall|i: int| 0 <= i < extended.len() implies
            accepts(links(extended.take(i)), (#[trigger] extended[i]).0, extended[i].1) by {
            if i < history.len() {
                assert(extended[i] == history[i]);
                assert(extended.take(i) =~= history.take(i));
            }
        }
        let older = links(history);
        let all = links(extended);
        assert(all =~= older.push(pair.1));
        assert forall|p: u64| #[trigger] available(after, p) == available(all, p) by {
            if available(after, p) {
                assert forall|i: int| 0 <= i < all.len()
                    implies !((#[trigger] all[i]).cap.0 < p < all[i].marker.0) by {
                    if i < older.len() { assert(all[i] == older[i]); }
                }
            } else if available(all, p) {
                assert(all[older.len() as int] == pair.1);
                assert forall|i: int| 0 <= i < older.len()
                    implies !((#[trigger] older[i]).cap.0 < p < older[i].marker.0) by {
                    assert(all[i] == older[i]);
                }
            }
        }
    } else {
        assert(extended[history.len() as int] == pair);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    with Ghost(preceding): Ghost<Seq<Named>>, Ghost(rows): Ghost<Seq<Named>>
    requires
        legal(preceding), represents(old(stack)@, preceding),
        projects(records@, project, rows),
    ensures
        ok == legal(preceding + rows),
        ok ==> represents(final(stack)@, preceding + rows),
))]
fn visit<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    stack: &mut Vec<RestoreLink>, records: &'a [E], project: Project,
) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            projects(records@, project, rows),
            at <= rows.len(),
            legal(preceding + rows.take(at as int)),
            represents(stack@, preceding + rows.take(at as int)),
        decreases rows.len() - at,
    ))]
    while at < records.len() {
        let pair = project(&records[at]);
        #[cfg(verus_keep_ghost)]
        let before = verus_exec_expr!(Ghost(stack@));
        let ok = extend(stack, pair.0, pair.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            let history = preceding + rows.take(at as int);
            advance(before@, history, pair, stack@, ok);
            assert(history.push(pair) =~= preceding + rows.take(at + 1));
            if !ok && legal(preceding + rows) {
                prefix(preceding + rows, preceding.len() + at + 1);
                assert(history.push(pair) =~= (preceding + rows).take(preceding.len() + at + 1));
            }
        }
        if !ok { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows.take(at as int) =~= rows); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    requires projects(compact@, older, first@), projects(full@, recent, last@),
    ensures ok == (
        last@.len() <= 64 && (first@.len() == 0 || last@.len() == 64) && legal(first@ + last@)
    ),
))]
pub(super) fn valid<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named, Recent: Fn(&'b B) -> Named>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent,
    #[cfg(verus_keep_ghost)] first: Ghost<Seq<Named>>,
    #[cfg(verus_keep_ghost)] last: Ghost<Seq<Named>>,
) -> bool {
    if full.len() > MAX_RESTORES || (!compact.is_empty() && full.len() != MAX_RESTORES) {
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(legal(Seq::empty())) by { reveal(legal); } }
    let mut stack = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(Seq::empty()), first }
    let prior_valid = visit(&mut stack, compact, older);
    #[cfg(verus_keep_ghost)]
    proof! { assert(Seq::empty() + first@ =~= first@); }
    if !prior_valid {
        #[cfg(verus_keep_ghost)]
        proof! {
            if legal(first@ + last@) {
                prefix(first@ + last@, first@.len() as int);
                assert((first@ + last@).take(first@.len() as int) =~= first@);
            }
        }
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { first, last }
    visit(&mut stack, full, recent)
}
