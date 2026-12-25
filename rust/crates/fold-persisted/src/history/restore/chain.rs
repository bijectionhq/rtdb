//! Validate reopened restores in their original order. Only the last
//! link supplies a name and a clock. Older links contribute their masked
//! positions, represented by disjoint nonempty open intervals.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::{RestoreLink, UndoneSpan};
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

pub open spec fn accepts(rows: Seq<RestoreLink>, name: Option<u64>, next: RestoreLink) -> bool {
    RestoreLink::successor(prior(rows), name, next) && available(rows, next.cap.0)
}

pub open spec fn survives(stack: Seq<UndoneSpan>, p: u64) -> bool {
    forall|i: int| 0 <= i < stack.len() ==> !((#[trigger] stack[i]).cap < p < stack[i].marker)
}

pub open spec fn ordered(stack: Seq<UndoneSpan>, head: Option<RestoreLink>) -> bool {
    &&& forall|i: int| 0 <= i < stack.len() ==> {
        &&& (#[trigger] stack[i]).cap + 1 < stack[i].marker
        &&& head is Some && stack[i].marker <= head.unwrap().marker.0
    }
    &&& forall|i: int, j: int| 0 <= i < j < stack.len()
        ==> (#[trigger] stack[i]).marker <= (#[trigger] stack[j]).cap
}

proof fn subsumed(stack: Seq<UndoneSpan>, keep: int, last: Option<RestoreLink>, next: RestoreLink)
    requires
        ordered(stack, last),
        0 <= keep <= stack.len(),
        last is Some ==> last.unwrap().marker.0 < next.marker.0,
        forall|i: int| 0 <= i < keep ==> (#[trigger] stack[i]).marker <= next.cap.0,
        forall|i: int| keep <= i < stack.len() ==> next.cap.0 <= (#[trigger] stack[i]).cap,
        next.cap.0 + 1 < next.marker.0,
    ensures ({
        let out = stack.take(keep).push(UndoneSpan { cap: next.cap.0, marker: next.marker.0 });
        &&& ordered(out, Some(next))
        &&& survives(stack, next.cap.0)
        &&& forall|p: u64| #[trigger] survives(out, p)
            == (survives(stack, p) && !(next.cap.0 < p < next.marker.0))
    }),
{
    let span = UndoneSpan { cap: next.cap.0, marker: next.marker.0 };
    let out = stack.take(keep).push(span);
    assert forall|i: int| 0 <= i < out.len() implies
        (#[trigger] out[i]).cap + 1 < out[i].marker <= next.marker.0 by {
        if i < keep { assert(out[i] == stack[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < out.len()
        implies (#[trigger] out[i]).marker <= (#[trigger] out[j]).cap by {
        assert(out[i] == stack[i]);
        if j < keep { assert(out[j] == stack[j]); }
    }
    assert forall|p: u64| #[trigger] survives(out, p)
        == (survives(stack, p) && !(next.cap.0 < p < next.marker.0)) by {
        if survives(out, p) {
            assert(out[keep] == span);
            assert forall|i: int| 0 <= i < stack.len()
                implies !((#[trigger] stack[i]).cap < p < stack[i].marker) by {
                if i < keep { assert(out[i] == stack[i]); }
            }
        } else if survives(stack, p) {
            let i = choose|i: int| 0 <= i < out.len() && (#[trigger] out[i]).cap < p < out[i].marker;
            if i < keep { assert(out[i] == stack[i]); }
        }
    }
}

} // verus!

/// Keep the union of masked positions. In particular, if every restore
/// is adjacent to its cap the whole validation uses no interval storage.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    requires ordered(old(stack)@, last),
    ensures
        ok == (RestoreLink::successor(last, name, next) && survives(old(stack)@, next.cap.0)),
        !ok ==> final(stack)@ == old(stack)@,
        ok ==> ordered(final(stack)@, Some(next)),
        ok ==> final(stack)@.len() <= old(stack)@.len() + 1,
        ok && next.cap.0 + 1 == next.marker.0 ==> final(stack)@ == old(stack)@,
        ok ==> forall|p: u64| #[trigger] survives(final(stack)@, p)
            == (survives(old(stack)@, p) && !(next.cap.0 < p < next.marker.0)),
))]
fn extend(
    stack: &mut Vec<UndoneSpan>, last: Option<RestoreLink>, name: Option<u64>, next: RestoreLink,
) -> bool {
    if !next.follows(last, name) { return false; }
    if next.cap.0 + 1 == next.marker.0 { return true; }
    let project = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *span))]
        |span: &UndoneSpan| -> UndoneSpan { *span }
    };
    let Some(keep) = UndoneSpan::retained_prefix(
        stack, next.cap.0, project,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(stack@) },
    ) else { return false; };
    #[cfg(verus_keep_ghost)]
    proof! { subsumed(stack@, keep as int, last, next); }
    stack.truncate(keep);
    stack.push(next.span());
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

pub(super) open spec fn contributes() -> spec_fn(Named) -> bool {
    |e: Named| e.1.cap.0 + 1 < e.1.marker.0
}

pub(super) open spec fn represents(stack: Seq<UndoneSpan>, history: Seq<Named>) -> bool {
    &&& ordered(stack, prior(links(history)))
    &&& stack.len() <= history.filter(contributes()).len()
    &&& history.filter(contributes()).len() <= history.len()
    &&& forall|p: u64| #[trigger] survives(stack, p) == available(links(history), p)
}

pub(super) open spec fn projects<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project, history: Seq<Named>,
) -> bool {
    &&& records.len() == history.len()
    &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(project, (&records[i],))
    &&& forall|i: int, reply: Named| 0 <= i < records.len()
        && #[trigger] call_ensures(project, (&records[i],), reply) ==> reply == history[i]
}

pub(super) open spec fn total_named<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project,
) -> bool {
    &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(project, (&records[i],))
    &&& forall|i: int, a: Named, b: Named| 0 <= i < records.len()
        && #[trigger] call_ensures(project, (&records[i],), a)
        && #[trigger] call_ensures(project, (&records[i],), b) ==> a == b
}

pub(super) open spec fn named_seq<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project,
) -> Seq<Named> {
    Seq::new(records.len(), |i: int| choose|reply: Named| call_ensures(project, (&records[i],), reply))
}

pub(super) proof fn total_named_projects<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project,
)
    requires total_named(records, project),
    ensures projects(records, project, named_seq(records, project)),
{
    let history = named_seq(records, project);
    assert forall|i: int, reply: Named| 0 <= i < records.len()
        && #[trigger] call_ensures(project, (&records[i],), reply) implies reply == history[i] by {
        assert(exists|y: Named| call_ensures(project, (&records[i],), y));
        let c = choose|y: Named| call_ensures(project, (&records[i],), y);
        assert(call_ensures(project, (&records[i],), c));
        assert(history[i] == c);
    }
}

pub(super) proof fn named_seq_matches<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: Seq<E>, project: Project, expected: Seq<Named>,
)
    requires
        total_named(records, project),
        records.len() == expected.len(),
        forall|i: int| 0 <= i < records.len() ==> #[trigger] call_ensures(project, (&records[i],), expected[i]),
    ensures
        named_seq(records, project) == expected,
{
    let history = named_seq(records, project);
    assert forall|i: int| 0 <= i < records.len() implies #[trigger] history[i] == expected[i] by {
        assert(call_ensures(project, (&records[i],), expected[i]));
        assert(exists|y: Named| call_ensures(project, (&records[i],), y));
        let c = choose|y: Named| call_ensures(project, (&records[i],), y);
        assert(call_ensures(project, (&records[i],), c));
        assert(history[i] == c);
    }
    assert(history =~= expected);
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

pub(super) proof fn extension(history: Seq<Named>, pair: Named)
    requires legal(history),
    ensures legal(history.push(pair)) == accepts(links(history), pair.0, pair.1),
{
    reveal(legal);
    let extended = history.push(pair);
    assert(extended.take(history.len() as int) =~= history);
    if accepts(links(history), pair.0, pair.1) {
        assert forall|i: int| 0 <= i < extended.len() implies
            accepts(links(extended.take(i)), (#[trigger] extended[i]).0, extended[i].1) by {
            if i < history.len() {
                assert(extended[i] == history[i]);
                assert(extended.take(i) =~= history.take(i));
            }
        }
    } else {
        assert(extended[history.len() as int] == pair);
    }
}

proof fn advance(
    before: Seq<UndoneSpan>, history: Seq<Named>, pair: Named, after: Seq<UndoneSpan>, ok: bool,
)
    requires
        legal(history), represents(before, history),
        ok == (RestoreLink::successor(prior(links(history)), pair.0, pair.1) && survives(before, pair.1.cap.0)),
        ok ==> ordered(after, Some(pair.1)),
        ok ==> after.len() <= before.len() + 1,
        ok && pair.1.cap.0 + 1 == pair.1.marker.0 ==> after == before,
        ok ==> forall|p: u64| #[trigger] survives(after, p)
            == (survives(before, p) && !(pair.1.cap.0 < p < pair.1.marker.0)),
    ensures
        ok == legal(history.push(pair)),
        ok ==> represents(after, history.push(pair)),
{
    extension(history, pair);
    let extended = history.push(pair);
    assert(ok == accepts(links(history), pair.0, pair.1));
    if ok {
        history.lemma_filter_push(pair, contributes());
        assert(after.len() <= extended.filter(contributes()).len());
        let older = links(history);
        let all = links(extended);
        assert(all =~= older.push(pair.1));
        assert forall|p: u64| #[trigger] survives(after, p) == available(all, p) by {
            if survives(after, p) {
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
    }
}

} // verus!

#[cfg(verus_keep_ghost)]
verus! {

/// Which restore a record of a fold names.
pub(super) type Naming<T> = spec_fn(T) -> Named;

/// The restores of a fold in the order in which they were done, whole and compact alike.
pub(super) open spec fn kept_line<A, B>(
    compact: Seq<A>, full: Seq<B>, older: Naming<A>, recent: Naming<B>,
) -> Seq<Named> {
    compact.map_values(older) + full.map_values(recent)
}

pub(super) open spec fn evicts<A, B, Evict: Fn(&B) -> A>(
    evict: Evict, older: Naming<A>, recent: Naming<B>,
) -> bool {
    &&& forall|row: &B| #[trigger] call_requires(evict, (row,))
    &&& forall|row: &B, short: A| #[trigger] call_ensures(evict, (row,), short) ==> older(short) == recent(*row)
}

} // verus!

/// Adds the restore `next` to those that a fold keeps, and makes the oldest whole one compact once there are more than
/// [`MAX_RESTORES`]. The line of restores gains exactly `next`. Gives back the record that is no longer kept whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|row: &B| #[trigger] call_requires(evict, (row,)),
    ensures
        forall|older: Naming<A>, recent: Naming<B>| #[trigger] evicts(evict, older, recent) ==>
            kept_line(final(compact)@, final(full)@, older, recent)
                == kept_line(old(compact)@, old(full)@, older, recent).push(recent(next)),
        old(full)@.len() <= 64 ==> final(full)@.len() <= 64,
        old(full)@.len() <= 64 && (old(compact)@.len() == 0 || old(full)@.len() == 64)
            ==> final(compact)@.len() == 0 || final(full)@.len() == 64,
        match out {
            Some(whole) => whole == old(full)@.push(next)[0],
            None => final(full)@ == old(full)@.push(next),
        },
))]
pub(super) fn keep<A, B, Evict: Fn(&B) -> A>(compact: &mut Vec<A>, full: &mut Vec<B>, next: B, evict: Evict) -> Option<B> {
    full.push(next);
    #[cfg(verus_keep_ghost)]
    let grown = verus_exec_expr!(Ghost(full@));
    if full.len() <= MAX_RESTORES {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|older: Naming<A>, recent: Naming<B>| #[trigger] evicts(evict, older, recent) implies
                kept_line(compact@, full@, older, recent)
                    == kept_line(old(compact)@, old(full)@, older, recent).push(recent(next)) by {
                assert(kept_line(compact@, full@, older, recent)
                    =~= kept_line(old(compact)@, old(full)@, older, recent).push(recent(next)));
            }
        }
        return None;
    }
    let whole = full.remove(0);
    compact.push(evict(&whole));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < full@.len() implies #[trigger] full@[j] == grown@[j + 1] by {}
        assert forall|older: Naming<A>, recent: Naming<B>| #[trigger] evicts(evict, older, recent) implies
            kept_line(compact@, full@, older, recent)
                == kept_line(old(compact)@, old(full)@, older, recent).push(recent(next)) by {
            assert(kept_line(compact@, full@, older, recent)
                =~= kept_line(old(compact)@, old(full)@, older, recent).push(recent(next)));
        }
    }
    Some(whole)
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    with Ghost(preceding): Ghost<Seq<Named>>, Ghost(rows): Ghost<Seq<Named>>
    requires
        legal(preceding), represents(old(stack)@, preceding),
        *old(last) == prior(links(preceding)),
        projects(records@, project, rows),
    ensures
        ok == legal(preceding + rows),
        ok ==> represents(final(stack)@, preceding + rows),
        ok ==> *final(last) == prior(links(preceding + rows)),
        ok ==> forall|i: int| 0 <= i < records@.len() ==> #[trigger] call_ensures(project, (&records@[i],), rows[i]),
        !ok ==> exists|k: int| 0 <= k < records@.len()
            && (forall|i: int| 0 <= i <= k ==> #[trigger] call_ensures(project, (&records@[i],), rows[i]))
            && !legal(preceding + #[trigger] rows.take(k + 1)),
))]
fn visit<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    stack: &mut Vec<UndoneSpan>, last: &mut Option<RestoreLink>, records: &'a [E], project: Project,
) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            projects(records@, project, rows),
            at <= rows.len(),
            legal(preceding + rows.take(at as int)),
            represents(stack@, preceding + rows.take(at as int)),
            *last == prior(links(preceding + rows.take(at as int))),
            forall|i: int| 0 <= i < at ==> #[trigger] call_ensures(project, (&records@[i],), rows[i]),
        decreases rows.len() - at,
    ))]
    while at < records.len() {
        let pair = project(&records[at]);
        #[cfg(verus_keep_ghost)]
        let before = verus_exec_expr!(Ghost(stack@));
        let ok = extend(stack, *last, pair.0, pair.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            let history = preceding + rows.take(at as int);
            advance(before@, history, pair, stack@, ok);
            assert(history.push(pair) =~= preceding + rows.take(at + 1));
            if !ok && legal(preceding + rows) {
                prefix(preceding + rows, preceding.len() + at + 1);
                assert(history.push(pair) =~= (preceding + rows).take(preceding.len() + at + 1));
            }
            if !ok {
                assert(forall|i: int| 0 <= i <= at ==> #[trigger] call_ensures(project, (&records@[i],), rows[i]));
                assert(!legal(preceding + rows.take(at + 1)));
            }
        }
        if !ok { return false; }
        *last = Some(pair.1);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows.take(at as int) =~= rows); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    requires total_named(compact@, older), total_named(full@, recent),
    ensures
        ok == (
            named_seq(full@, recent).len() <= 64
                && (named_seq(compact@, older).len() == 0 || named_seq(full@, recent).len() == 64)
                && legal(named_seq(compact@, older) + named_seq(full@, recent))
        ),
        forall|first: Seq<Named>, last: Seq<Named>|
            #[trigger] projects(compact@, older, first) && #[trigger] projects(full@, recent, last) ==>
            ok == (last.len() <= 64 && (first.len() == 0 || last.len() == 64) && legal(first + last)),
))]
pub(super) fn valid<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named, Recent: Fn(&'b B) -> Named>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent,
) -> bool {
    #[cfg(verus_keep_ghost)]
    let first: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(compact@, older)));
    #[cfg(verus_keep_ghost)]
    let last: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(full@, recent)));
    #[cfg(verus_keep_ghost)]
    proof! {
        total_named_projects(compact@, older);
        total_named_projects(full@, recent);
    }
    if full.len() > MAX_RESTORES || (!compact.is_empty() && full.len() != MAX_RESTORES) {
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(legal(Seq::empty())) by { reveal(legal); } }
    let mut stack = Vec::new();
    let mut tip = None;
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(Seq::empty()), first }
    let prior_valid = visit(&mut stack, &mut tip, compact, older);
    #[cfg(verus_keep_ghost)]
    proof! { assert(Seq::empty() + first@ =~= first@); }
    if !prior_valid {
        #[cfg(verus_keep_ghost)]
        proof! {
            if legal(first@ + last@) {
                prefix(first@ + last@, first@.len() as int);
                assert((first@ + last@).take(first@.len() as int) =~= first@);
            }
            let k = choose|k: int| 0 <= k < compact@.len()
                && (forall|i: int| 0 <= i <= k ==> #[trigger] call_ensures(older, (&compact@[i],), first@[i]))
                && !legal(Seq::empty() + #[trigger] first@.take(k + 1));
            assert forall|f2: Seq<Named>, l2: Seq<Named>|
                #[trigger] projects(compact@, older, f2) && #[trigger] projects(full@, recent, l2) implies !legal(f2 + l2) by {
                assert forall|i: int| 0 <= i <= k implies f2[i] == first@[i] by {
                    assert(call_ensures(older, (&compact@[i],), first@[i]));
                }
                assert(Seq::empty() + first@.take(k + 1) =~= f2.take(k + 1));
                assert((f2 + l2).take(k + 1) =~= f2.take(k + 1));
                if legal(f2 + l2) { prefix(f2 + l2, k + 1); }
            }
        }
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { first, last }
    let ok = visit(&mut stack, &mut tip, full, recent);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|f2: Seq<Named>, l2: Seq<Named>|
            #[trigger] projects(compact@, older, f2) && #[trigger] projects(full@, recent, l2) implies ok == legal(f2 + l2) by {
            assert(f2 =~= first@) by {
                assert forall|i: int| 0 <= i < compact@.len() implies f2[i] == first@[i] by {
                    assert(call_ensures(older, (&compact@[i],), first@[i]));
                }
            }
            if ok {
                assert(l2 =~= last@) by {
                    assert forall|i: int| 0 <= i < full@.len() implies l2[i] == last@[i] by {
                        assert(call_ensures(recent, (&full@[i],), last@[i]));
                    }
                }
            } else {
                let k = choose|k: int| 0 <= k < full@.len()
                    && (forall|i: int| 0 <= i <= k ==> #[trigger] call_ensures(recent, (&full@[i],), last@[i]))
                    && !legal(first@ + #[trigger] last@.take(k + 1));
                assert forall|i: int| 0 <= i <= k implies l2[i] == last@[i] by {
                    assert(call_ensures(recent, (&full@[i],), last@[i]));
                }
                assert(first@ + last@.take(k + 1) =~= (f2 + l2).take(f2.len() + k + 1));
                if legal(f2 + l2) { prefix(f2 + l2, f2.len() + k + 1); }
            }
        }
    }
    ok
}
