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
fn every_use_keeps_the_chain<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: B, uses: &[Use],
) -> (out: B)
    requires stands(*level, books.sheet()),
    ensures
        stands(*level, out.sheet()),
        out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int],
        forall|i: int| books.seen().len() <= i < out.seen().len() ==> covered(*level, #[trigger] out.seen()[i]),
{
    let ghost at_first = books.sheet().held[level.depth as int];
    let ghost first = books.seen().len();
    let mut books = books;
    let mut one = 0usize;
    let mut two = 0usize;
    let mut at = 0usize;
    while at < uses.len()
        invariant
            at <= uses@.len(),
            at_first >= 0,
            stands(*level, books.sheet()),
            books.sheet().held[level.depth as int] == at_first + one + two,
            first <= books.seen().len(),
            forall|i: int| first <= i < books.seen().len() ==> covered(*level, #[trigger] books.seen()[i]),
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
fn returned<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: B, held: usize, bytes: usize,
) -> (out: B)
    requires stands(*level, books.sheet()), bytes <= held <= books.sheet().held[level.depth as int],
    ensures
        stands(*level, out.sheet()),
        out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int] - bytes,
        books.seen().len() <= out.seen().len(),
        forall|i: int| 0 <= i < books.seen().len() ==> #[trigger] out.seen()[i] == books.seen()[i],
        forall|i: int| books.seen().len() <= i < out.seen().len() ==> covered(*level, #[trigger] out.seen()[i]),
{
    let ghost start = books.sheet();
    let mut books = books;
    books.work_for(level, held);
    proof { others_below_do_not_matter(*level, start, books.sheet()); }
    give_at(level, &mut books, bytes);
    books
}

/// LEVEL-2: a claim goes back once, at every budget of the chain.
fn a_claim_goes_back_once<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: B, bytes: usize,
) -> (out: B)
    requires stands(*level, books.sheet()),
    ensures
        stands(*level, out.sheet()),
        out.sheet().held[level.depth as int] == books.sheet().held[level.depth as int],
{
    let ghost start = books.sheet();
    let mut books = books;
    books.work_for(level, 0);
    proof { others_below_do_not_matter(*level, start, books.sheet()); }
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
        above(child) == Some(parent), parent.depth + 1 == child.depth, stands(parent, sheet),
        if child.up is Prepaid { 0 <= paid <= sheet.held[parent.depth as int] } else { paid == 0 },
    ensures stands(child, opened(child, parent, sheet, paid)),
{
    let after = opened(child, parent, sheet, paid);
    let shifted = Sheet { others: after.others, ..sheet };
    others_below_do_not_matter(parent, sheet, shifted);
    same_above(parent, shifted, after);
}

}
