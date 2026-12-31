// What a chain of budgets of any depth keeps over any sequence of claims and returns.

use crate::levels::*;
use vstd::prelude::*;

verus! {

pub enum Use {
    TakeOne(usize),
    TakeTwo(usize),
    GiveOne(usize),
    GiveTwo(usize),
    /// Bytes pass from the first holder to the second, and no budget hears of it.
    Move(usize),
}

/// LEVEL-1: over any claims, refusals and returns of two holders of one budget, what is held is what was taken: at this budget by
/// the two, and at every budget above it by the one below. No budget passes its limit. At no single step in between does a budget
/// show less than the one below it holds. When both have given back, the budget shows what it showed before.
fn every_use_keeps_the_chain<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, uses: &[Use],
) -> (out: Journal<B>)
    requires books.consistent() ==> at_rest(*level, books.sheet()),
    ensures
        out.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.sheet())
            &&& out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int]
            &&& out.sheet().others == books.sheet().others
            &&& books.seen().len() <= out.seen().len()
            &&& counters(*level) > 0 ==> books.seen().len() + 2 * counters(*level) <= out.seen().len()
            &&& forall|i: int| 0 <= i < books.seen().len() ==> #[trigger] out.seen()[i] == books.seen()[i]
            &&& forall|i: int| books.seen().len() <= i < out.seen().len() ==> covered(*level, #[trigger] out.seen()[i])
            &&& forall|i: int| books.seen().len() <= i < out.seen().len() ==>
                (#[trigger] out.seen()[i]).others == books.sheet().others
                && out.seen()[i].held[level.depth as int] >= books.sheet().held[level.depth as int]
        },
{
    proof { reveal(at_rest); }
    let ghost initial = books.consistent();
    let ghost at_first = books.sheet().held[level.depth as int];
    let ghost earlier = books.seen();
    let ghost first = earlier.len();
    let ghost others = books.sheet().others;
    let mut books = books;
    let mut one = 0usize;
    let mut two = 0usize;
    let mut at = 0usize;
    while at < uses.len()
        invariant
            at <= uses@.len(),
            books.consistent() ==> initial,
            books.consistent() ==> at_first >= 0,
            books.consistent() ==> at_rest(*level, books.sheet()),
            books.consistent() ==> books.sheet().held[level.depth as int] == at_first + one + two,
            books.consistent() ==> books.sheet().others == others,
            books.consistent() ==> first <= books.seen().len(),
            books.consistent() ==> forall|i: int| 0 <= i < first ==> #[trigger] books.seen()[i] == earlier[i],
            books.consistent() ==> forall|i: int| first <= i < books.seen().len() ==> covered(*level, #[trigger] books.seen()[i]),
            books.consistent() ==> forall|i: int| first <= i < books.seen().len() ==> (#[trigger] books.seen()[i]).others == others
                && books.seen()[i].held[level.depth as int] >= at_first,
        decreases uses@.len() - at,
    {
        match &uses[at] {
            Use::TakeOne(bytes) => {
                if one.checked_add(*bytes).is_some() && take_at(level, &mut books, *bytes).is_ok() { one += *bytes; }
            }
            Use::TakeTwo(bytes) => {
                if two.checked_add(*bytes).is_some() && take_at(level, &mut books, *bytes).is_ok() { two += *bytes; }
            }
            Use::GiveOne(bytes) => {
                let bytes = if *bytes < one { *bytes } else { one };
                books = returned(level, books, one, bytes);
                one -= bytes;
            }
            Use::GiveTwo(bytes) => {
                let bytes = if *bytes < two { *bytes } else { two };
                books = returned(level, books, two, bytes);
                two -= bytes;
            }
            Use::Move(bytes) => {
                if *bytes <= one && two.checked_add(*bytes).is_some() {
                    one -= *bytes;
                    two += *bytes;
                }
            }
        }
        at += 1;
    }
    books = returned(level, books, one, one);
    books = returned(level, books, two, two);
    books
}

/// A holder of `held` bytes gives back `bytes` of them.
fn returned<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, held: usize, bytes: usize,
) -> (out: Journal<B>)
    requires books.consistent() ==> (at_rest(*level, books.sheet()) && bytes <= held <= books.sheet().held[level.depth as int]),
    ensures
        out.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.sheet())
            &&& out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int] - bytes
            &&& out.sheet().others == books.sheet().others
            &&& watched(*level, books.sheet(), books.seen(), out.seen(), out.sheet().held[level.depth as int])
            &&& books.seen().len() <= out.seen().len()
            &&& counters(*level) > 0 ==> out.seen().len() == books.seen().len() + counters(*level)
            &&& forall|i: int| 0 <= i < books.seen().len() ==> #[trigger] out.seen()[i] == books.seen()[i]
            &&& forall|i: int| books.seen().len() <= i < out.seen().len() ==> covered(*level, #[trigger] out.seen()[i])
        },
{
    let mut books = books;
    give_at(level, &mut books, bytes);
    books
}

/// LEVEL-2: a claim goes back once, at every budget of the chain.
fn a_claim_goes_back_once<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, bytes: usize,
) -> (out: Journal<B>)
    requires books.consistent() ==> at_rest(*level, books.sheet()),
    ensures
        out.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.sheet())
            &&& out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int]
        },
{
    proof { reveal(at_rest); }
    let mut books = books;
    if take_at(level, &mut books, bytes).is_ok() {
        give_at(level, &mut books, bytes);
    }
    books
}

/// The sheet once `child` is open: it holds nothing, and of what its parent holds it took only what a lease `paid`.
pub open spec fn opened<C, T, E, L>(child: Level<C, T, E, L>, parent: Level<C, T, E, L>, sheet: Sheet, paid: int) -> Sheet {
    Sheet {
        held: sheet.held.insert(child.depth as int, 0),
        beside: sheet.beside.insert(child.depth as int, paid),
        others: sheet.others.insert(parent.depth as int, sheet.held[parent.depth as int] - paid),
    }
}

/// LEVEL-3: a chain stands from the start, so LEVEL-1 speaks of every budget that `level` opens.
proof fn a_new_budget_stands<C, T, E, L>(child: Level<C, T, E, L>, parent: Level<C, T, E, L>, sheet: Sheet, paid: int)
    requires
        above(child) == Some(parent), parent.depth + 1 == child.depth, at_rest(parent, sheet),
        if child.up is Prepaid { 0 <= paid <= sheet.held[parent.depth as int] } else { paid == 0 },
    ensures at_rest(child, opened(child, parent, sheet, paid)),
{
    reveal(at_rest);
    let after = opened(child, parent, sheet, paid);
    let shifted = Sheet { others: after.others, ..sheet };
    others_below_do_not_matter(parent, sheet, shifted);
    same_above(parent, shifted, after);
}

/// Two disjoint contributions to the same counters.
/// A prepayment or another holder's bytes must be apportioned once, just like bytes held directly.
#[verifier::opaque]
pub open spec fn contributions<C, T, E, L>(
    level: Level<C, T, E, L>, one: Sheet, two: Sheet, total: Sheet,
) -> bool
    decreases level.depth,
{
    let at = level.depth as int;
    &&& total.held[at] == one.held[at] + two.held[at]
    &&& total.beside[at] == one.beside[at] + two.beside[at]
    &&& total.others[at] == one.others[at] + two.others[at]
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && contributions(parent, one, two, total),
        None => true,
    }
}

#[verifier::opaque]
pub open spec fn fit_together<C, T, E, L>(level: Level<C, T, E, L>, one: Sheet, two: Sheet) -> bool
    decreases level.depth,
{
    let at = level.depth as int;
    &&& one.held[at] + two.held[at] <= level.limit
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && fit_together(parent, one, two),
        None => true,
    }
}

/// LEVEL-4: snapshots from any two points in the histories covered by LEVEL-1.
/// All parent, share, overdraft and lease inequalities compose, even during rollback.
/// The remaining condition is exactly that each shared counter admits the combined charge.
proof fn concurrent_snapshots<C, T, E, L>(
    level: Level<C, T, E, L>, one: Sheet, two: Sheet, total: Sheet,
)
    requires covered(level, one), covered(level, two), contributions(level, one, two, total),
    ensures
        total.others[level.depth as int] == one.others[level.depth as int] + two.others[level.depth as int],
        part(total, level.depth as int) == part(one, level.depth as int) + part(two, level.depth as int),
        covered(level, total) <==> fit_together(level, one, two),
        at_rest(level, one) && at_rest(level, two) ==> (at_rest(level, total) <==> fit_together(level, one, two)),
    decreases level.depth,
{
    reveal(at_rest);
    reveal(covered);
    reveal_with_fuel(contributions, 1);
    reveal_with_fuel(fit_together, 1);
    if let Some(parent) = above(level) {
        concurrent_snapshots(parent, one, two, total);
        let at = parent.depth as int;
        assert(part(total, at) == part(one, at) + part(two, at));
        assert(covers(level, total, part(total, at)));
        if at_rest(level, one) && at_rest(level, two) {
            assert(tight(level, total, part(total, at), 0));
        }
    }
}

/// Add the two contributions at every depth, including counters that a refusal will unwind.
#[verifier::opaque]
spec fn combined(one: Sheet, two: Sheet, depth: int) -> Sheet
    decreases depth,
{
    let up = if depth <= 0 {
        Sheet { held: Map::empty(), beside: Map::empty(), others: Map::empty() }
    } else {
        combined(one, two, depth - 1)
    };
    Sheet {
        held: up.held.insert(depth, one.held[depth] + two.held[depth]),
        beside: up.beside.insert(depth, one.beside[depth] + two.beside[depth]),
        others: up.others.insert(depth, one.others[depth] + two.others[depth]),
    }
}

proof fn combined_at(one: Sheet, two: Sheet, depth: int, at: int)
    requires 0 <= at <= depth,
    ensures
        combined(one, two, depth).held.dom().contains(at),
        combined(one, two, depth).beside.dom().contains(at),
        combined(one, two, depth).others.dom().contains(at),
        combined(one, two, depth).held[at] == one.held[at] + two.held[at],
        combined(one, two, depth).beside[at] == one.beside[at] + two.beside[at],
        combined(one, two, depth).others[at] == one.others[at] + two.others[at],
    decreases depth,
{
    reveal_with_fuel(combined, 1);
    if at < depth { combined_at(one, two, depth - 1, at); }
}

proof fn combined_path<C, T, E, L>(level: Level<C, T, E, L>, one: Sheet, two: Sheet, depth: int)
    requires covered(level, one), level.depth <= depth,
    ensures contributions(level, one, two, combined(one, two, depth)),
    decreases level.depth,
{
    reveal(covered);
    reveal_with_fuel(contributions, 1);
    combined_at(one, two, depth, level.depth as int);
    if let Some(parent) = above(level) { combined_path(parent, one, two, depth); }
}

/// Choose an independent stopping point in each recorded walk, including the middle of a rollback.
/// This constructs the joint sheet from the walks, without requiring a proposed total as input.
fn paired_histories<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, one: Journal<B>, two: Journal<B>, first: &[Use], second: &[Use],
) -> (out: (Journal<B>, Journal<B>))
    requires at_rest(*level, one.sheet()), at_rest(*level, two.sheet()),
    ensures
        out.0.consistent() && out.1.consistent() ==> {
            &&& one.consistent() && two.consistent()
            &&& out.0.seen().len() >= one.seen().len()
            &&& out.1.seen().len() >= two.seen().len()
            &&& counters(*level) > 0 ==> out.0.seen().len() >= one.seen().len() + 2 * counters(*level)
                && out.1.seen().len() >= two.seen().len() + 2 * counters(*level)
            &&& forall|i: int, j: int| one.seen().len() <= i < out.0.seen().len()
                && two.seen().len() <= j < out.1.seen().len() ==> (
                    #[trigger] fit_together(*level, out.0.seen()[i], out.1.seen()[j])
                    <==> covered(*level, combined(out.0.seen()[i], out.1.seen()[j], level.depth as int)))
            &&& at_rest(*level, combined(out.0.sheet(), out.1.sheet(), level.depth as int))
                <==> fit_together(*level, out.0.sheet(), out.1.sheet())
            &&& combined(out.0.sheet(), out.1.sheet(), level.depth as int).held[level.depth as int]
                == one.sheet().held[level.depth as int] + two.sheet().held[level.depth as int]
        },
{
    let ghost a = one.seen().len();
    let ghost b = two.seen().len();
    let left = every_use_keeps_the_chain(level, one, first);
    let right = every_use_keeps_the_chain(level, two, second);
    proof {
        if left.consistent() && right.consistent() {
            let depth = level.depth as int;
            assert forall|i: int, j: int| a <= i < left.seen().len() && b <= j < right.seen().len()
                implies (#[trigger] fit_together(*level, left.seen()[i], right.seen()[j])
                    <==> covered(*level, combined(left.seen()[i], right.seen()[j], depth))) by {
                let x = left.seen()[i];
                let y = right.seen()[j];
                combined_path(*level, x, y, depth);
                concurrent_snapshots(*level, x, y, combined(x, y, depth));
            }
            let x = left.sheet();
            let y = right.sheet();
            at_rest_covers(*level, x);
            at_rest_covers(*level, y);
            combined_path(*level, x, y, depth);
            combined_at(x, y, depth, depth);
            concurrent_snapshots(*level, x, y, combined(x, y, depth));
        }
    }
    (left, right)
}

/// LEVEL-5: a rival takes bytes between our load and the exchange, then gives them back.
/// The observation can be arbitrary, including a count from before a release.
/// Each successful exchange and return contributes exactly one step.
fn delayed_root_charge<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, observed: usize, bytes: usize, rival: usize,
) -> (out: (Journal<B>, bool, bool))
    requires level.up is Root, at_rest(*level, books.sheet()),
    ensures
        out.0.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.0.sheet())
            &&& out.1 ==> observed + bytes <= level.limit
            &&& out.1 && out.2 ==> books.sheet().held[level.depth as int] + bytes + rival <= level.limit
            &&& out.0.sheet().held[level.depth as int]
                == books.sheet().held[level.depth as int] + if out.1 { bytes as int } else { 0 }
            &&& out.0.seen().len() == books.seen().len() + (if out.1 { 1int } else { 0 }) + (if out.2 { 2int } else { 0 })
        },
{
    proof { reveal(at_rest); reveal(counters); }
    let mut books = books;
    let competing = take_at(level, &mut books, rival).is_ok();
    let charged = count(level, &mut books, observed, bytes).is_ok();
    assert(books.consistent() ==> at_rest(*level, books.sheet()));
    if competing { give_at(level, &mut books, rival); }
    (books, charged, competing)
}

/// A refusal of an ordinary or shared chain names the actual request.
/// The refusing counter was never charged, and all prior charges were cancelled.
proof fn paired_changes<'a, C, T, E, L>(
    level: Level<C, T, E, L>, bytes: usize, why: Denied<'a, C, T, E, L>, changes: int,
)
    requires counters(level) > 0, rolled_back(level, bytes, why, changes),
    ensures
        0 <= changes < 2 * counters(level),
        changes % 2 == 0,
        match why {
            Denied::Full { level: at, bytes: requested, .. } => at.depth <= level.depth && requested == bytes,
            Denied::TooLarge { .. } | Denied::Lent { .. } => false,
        },
    decreases level.depth,
{
    reveal(counters);
    reveal(rolled_back);
    if no_room(level, bytes, why) && changes == 2 * (counters(level) - 1) { return; }
    match level.up {
        Up::Under(_) => paired_changes(crate::levels::above(level)->Some_0, bytes, why, changes),
        Up::Shared(_, _) => {
            let parent = crate::levels::above(level)->Some_0;
            if rolled_back(parent, bytes, why, changes - 2) {
                paired_changes(parent, bytes, why, changes - 2);
            }
        },
        Up::Root | Up::TooDeep | Up::Beyond(_, _) | Up::Prepaid(_, _) => {},
    }
}

/// LEVEL-6: a complete claim and release visit every counter twice, including
/// the tenant's share. A failed claim visits strictly fewer, also in pairs.
fn charge_and_return<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, amount: usize,
) -> (out: (Journal<B>, bool))
    requires books.consistent() ==> at_rest(*level, books.sheet()), counters(*level) > 0,
    ensures
        out.0.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.0.sheet())
            &&& out.0.sheet().held[level.depth as int] == books.sheet().held[level.depth as int]
            &&& (out.0.seen().len() - books.seen().len()) % 2 == 0
            &&& out.1 ==> out.0.seen().len() == books.seen().len() + 2 * counters(*level)
            &&& !out.1 ==> out.0.seen().len() < books.seen().len() + 2 * counters(*level)
        },
{
    let ghost start = books.seen().len();
    proof { reveal(at_rest); }
    let mut books = books;
    match take_at(level, &mut books, amount) {
        Ok(()) => {
            give_at(level, &mut books, amount);
            (books, true)
        },
        Err(why) => {
            proof { if books.consistent() { paired_changes(*level, amount, why, books.seen().len() - start); } }
            (books, false)
        },
    }
}

/// The same live bytes are present in every counter and tenant share on the path.
#[verifier::opaque]
pub open spec fn retains<C, T, E, L>(
    level: Level<C, T, E, L>, before: Sheet, now: Sheet, change: int,
) -> bool
    decreases level.depth,
{
    let at = level.depth as int;
    &&& before.held[at] + change <= now.held[at] <= level.limit
    &&& (level.up is Shared ==> before.beside[at] + change <= now.beside[at])
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && retains(parent, before, now, change),
        None => true,
    }
}

#[verifier::opaque]
pub open spec fn fits_everywhere<C, T, E, L>(
    level: Level<C, T, E, L>, before: Sheet, amount: int,
) -> bool
    decreases level.depth,
{
    &&& before.held[level.depth as int] + amount <= level.limit
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && fits_everywhere(parent, before, amount),
        None => true,
    }
}

/// A leaf count bounds every ancestor during an ordinary or shared walk.
/// A parent can be ahead of its child, but it cannot count a sibling's bytes for the child.
proof fn retained_along_path<C, T, E, L>(
    level: Level<C, T, E, L>, before: Sheet, now: Sheet, change: int,
)
    requires
        counters(level) > 0, at_rest(level, before), covered(level, now),
        before.others == now.others,
        before.held[level.depth as int] + change <= now.held[level.depth as int],
    ensures retains(level, before, now, change), fits_everywhere(level, before, change),
    decreases level.depth,
{
    reveal(at_rest);
    reveal(covered);
    reveal(counters);
    reveal_with_fuel(retains, 1);
    reveal_with_fuel(fits_everywhere, 1);
    if let Some(parent) = above(level) {
        let at = parent.depth as int;
        assert(part(now, at) >= part(before, at) + change);
        retained_along_path(parent, before, now, change);
    }
}

/// LEVEL-7: while one claim is live, a second one either rolls back or is released.
/// At every intermediate step the first charge remains in every ancestor and share.
/// The two opposite bounds at the end give the exact balance for the entire path.
fn overlapping_claims<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, first: usize, second: usize,
) -> (out: (Journal<B>, bool, bool))
    requires books.consistent() ==> at_rest(*level, books.sheet()), counters(*level) > 0,
    ensures
        out.0.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.0.sheet())
            &&& out.0.sheet().others == books.sheet().others
            &&& retains(*level, books.sheet(), out.0.sheet(), if out.1 { first as int } else { 0 })
            &&& retains(*level, out.0.sheet(), books.sheet(), if out.1 { -(first as int) } else { 0 })
            &&& out.1 && out.2 ==> fits_everywhere(*level, books.sheet(), first + second)
            &&& out.1 ==> forall|i: int| books.seen().len() + counters(*level) <= i < out.0.seen().len()
                ==> retains(*level, books.sheet(), #[trigger] out.0.seen()[i], first as int)
        },
{
    proof { reveal(at_rest); }
    let ghost start = books.sheet();
    let mut books = books;
    let kept = take_at(level, &mut books, first).is_ok();
    let ghost left = books.sheet();
    let ghost prior = books.seen();
    let ghost charge = if kept { first as int } else { 0int };
    let joined = take_at(level, &mut books, second).is_ok();
    if joined {
        let ghost both = books.sheet();
        let ghost middle = books.seen();
        proof {
            if books.consistent() {
                at_rest_covers(*level, both);
                retained_along_path(*level, start, both, charge + second);
            }
        }
        give_at(level, &mut books, second);
        proof {
            if books.consistent() {
                then_watched(*level, left, both, prior, middle, books.seen(), left.held[level.depth as int]);
            }
        }
    }
    proof {
        if books.consistent() {
            let end = books.sheet();
            at_rest_covers(*level, end);
            at_rest_covers(*level, start);
            retained_along_path(*level, start, end, charge);
            retained_along_path(*level, end, start, -charge);
            let seen = books.seen();
            assert forall|i: int| prior.len() <= i < seen.len()
                implies retains(*level, start, #[trigger] seen[i], charge) by {
                assert(passes(*level, left, seen[i], left.held[level.depth as int]));
                retained_along_path(*level, start, seen[i], charge);
            }
        }
    }
    (books, kept, joined)
}

/// LEVEL-8: a third holder keeps a charge across any sequence of the two other holders' uses.
/// Only the third holder's own admission and release are outside the observation interval.
fn live_across_uses<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, live: usize, uses: &[Use],
) -> (out: (Journal<B>, bool))
    requires books.consistent() ==> at_rest(*level, books.sheet()), counters(*level) > 0,
    ensures
        out.0.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.0.sheet())
            &&& out.0.sheet().others == books.sheet().others
            &&& out.0.sheet().held[level.depth as int] == books.sheet().held[level.depth as int]
            &&& retains(*level, books.sheet(), out.0.sheet(), 0)
            &&& retains(*level, out.0.sheet(), books.sheet(), 0)
            &&& forall|i: int| 0 <= i < books.seen().len() ==> #[trigger] out.0.seen()[i] == books.seen()[i]
            &&& out.1 ==> books.seen().len() + 4 * counters(*level) <= out.0.seen().len()
            &&& out.1 ==> forall|i: int| books.seen().len() + counters(*level) <= i < out.0.seen().len() - counters(*level)
                ==> retains(*level, books.sheet(), #[trigger] out.0.seen()[i], live as int)
        },
{
    proof { reveal(at_rest); }
    let ghost start = books.sheet();
    let mut books = books;
    let admitted = take_at(level, &mut books, live).is_ok();
    if admitted {
        let ghost first = books.seen().len();
        books = every_use_keeps_the_chain(level, books, uses);
        let ghost history = books.seen();
        give_at(level, &mut books, live);
        proof {
            if books.consistent() {
                let seen = books.seen();
                assert forall|i: int| first <= i < history.len()
                    implies retains(*level, start, #[trigger] seen[i], live as int) by {
                    assert(seen[i] == history[i]);
                    retained_along_path(*level, start, history[i], live as int);
                }
            }
        }
    }
    proof {
        if books.consistent() {
            let end = books.sheet();
            at_rest_covers(*level, end);
            at_rest_covers(*level, start);
            retained_along_path(*level, start, end, 0);
            retained_along_path(*level, end, start, 0);
        }
    }
    (books, admitted)
}

/// A competing claim can be refused, charged against an existing grant, or funded by its payer.
/// On return the payer may reclaim unused slack, but never the funding for another live holder.
fn prepaid_round_trip<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, payer: &Level<C, T, E, L>, books: Journal<B>, request: usize,
) -> (out: (Journal<B>, bool))
    requires
        level.up is Prepaid, above(*level) == Some(*payer), at_rest(*level, books.sheet()),
    ensures
        out.0.consistent() ==> {
            &&& books.consistent()
            &&& at_rest(*level, out.0.sheet())
            &&& out.0.sheet().held[level.depth as int] == books.sheet().held[level.depth as int]
            &&& out.0.sheet().held[payer.depth as int] - books.sheet().held[payer.depth as int]
                == out.0.sheet().beside[level.depth as int] - books.sheet().beside[level.depth as int]
            &&& !out.1 ==> out.0.sheet().held[payer.depth as int] == books.sheet().held[payer.depth as int]
            &&& out.0.sheet().held[payer.depth as int] <= books.sheet().held[payer.depth as int] + request
            &&& out.0.sheet().beside[level.depth as int] < books.sheet().beside[level.depth as int]
                ==> out.0.sheet().beside[level.depth as int] >= books.sheet().held[level.depth as int]
        },
{
    proof { reveal(at_rest); }
    let ghost start = books.sheet();
    let mut books = books;
    let charged = take_at(level, &mut books, request).is_ok();
    if charged { give_at(level, &mut books, request); }
    proof {
        if books.consistent() {
            let last = books.sheet();
            assert(part(start, payer.depth as int) == start.beside[level.depth as int]);
            assert(part(last, payer.depth as int) == last.beside[level.depth as int]);
            assert(last.others == start.others);
        }
    }
    (books, charged)
}

}
