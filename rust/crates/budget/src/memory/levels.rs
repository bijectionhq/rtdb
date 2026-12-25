//! A budget, the one kind that it has, and what a claim does to it and to every budget above it.
//!
//! Each budget stands under at most one other. A claim is taken from the topmost one first and counted at the budget itself last.
//! What goes back leaves in the other order. So whoever looks in between sees more held above than below, never less.
//! [`take_at`] and [`give_at`] call themselves for the budget above, and no chain has more than [`MOST_LEVELS`].
//!
//! `verification/verus/budget_level` proves that over a whole chain what is held is what was taken, after every claim, refusal
//! and return, and that no budget passes its limit. [`Books`] is the port to what other threads move as well: shared counters,
//! and two locks.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::held::{Account, admitted};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::held::Ledger;

/// The most budgets of one chain. The code opens about twelve, and a claim calls itself once for each.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub const MOST_LEVELS: usize = 32;

/// What stands above a budget, and so its kind.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub enum Up<C, T, E, L> {
    /// Nothing: the memory of a node.
    Root,
    /// The chain was full already. This budget admits nothing.
    TooDeep,
    Under(Arc<Level<C, T, E, L>>),
    /// Beside its parent, a budget with a share asks for a part of what the databases of a node share.
    Shared(Arc<Level<C, T, E, L>>, T),
    /// An overdraft holds what its parent has no room for beyond it.
    Beyond(Arc<Level<C, T, E, L>>, E),
    /// The budget above paid for this one before. Once the lease is settled it follows what is held.
    Prepaid(Arc<Level<C, T, E, L>>, L),
}

/// One budget. `C` is what it counts, `T` a share, `E` what an overdraft holds beyond its parent and `L` a lease.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct Level<C, T, E, L> {
    pub(super) up: Up<C, T, E, L>,
    pub(super) limit: usize,
    /// How many budgets stand above this one.
    pub(super) depth: usize,
    pub(super) state: C,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Shown {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<B> Shown for B {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Amount {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<G> Amount for G {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// What the budgets of one chain hold, each at its depth.
pub ghost struct Sheet {
    pub held: Map<int, int>,
    /// What a budget took beside its parent: its share, its excess, or its lease.
    pub beside: Map<int, int>,
    /// Of what a budget holds, the part that others took than the one budget below it, or the one reservation on it.
    pub others: Map<int, int>,
}

pub trait Shown {
    spec fn sheet(&self) -> Sheet;

    /// The sheet after each single step so far.
    spec fn seen(&self) -> Seq<Sheet>;
}

pub trait Amount {
    spec fn amount(&self) -> int;
}

pub open spec fn above<C, T, E, L>(level: Level<C, T, E, L>) -> Option<Level<C, T, E, L>> {
    match level.up {
        Up::Root => None,
        Up::TooDeep => None,
        Up::Under(parent) => Some(*parent),
        Up::Shared(parent, _) => Some(*parent),
        Up::Beyond(parent, _) => Some(*parent),
        Up::Prepaid(payer, _) => Some(*payer),
    }
}

/// What the holder below took of the budget at `depth`.
pub open spec fn part(sheet: Sheet, depth: int) -> int { sheet.held[depth] - sheet.others[depth] }

/// The budget above gave `given`, which is what `level` holds and `more`.
pub open spec fn tight<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet, given: int, more: int) -> bool {
    let at = level.depth as int;
    match level.up {
        Up::Root | Up::TooDeep => true,
        Up::Under(_) => given == sheet.held[at] + more,
        Up::Shared(_, _) => given == sheet.held[at] + more && sheet.beside[at] == sheet.held[at] + more,
        Up::Beyond(_, _) => given + sheet.beside[at] == sheet.held[at] + more && sheet.beside[at] >= 0 && given >= 0,
        Up::Prepaid(_, _) => given == sheet.beside[at] && sheet.beside[at] >= 0,
    }
}

/// The budget above gave at least what `level` holds. An overdraft counts with its excess, and a lease stands for what was paid.
pub open spec fn covers<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet, given: int) -> bool {
    let at = level.depth as int;
    match level.up {
        Up::Root | Up::TooDeep => true,
        Up::Under(_) => given >= sheet.held[at],
        Up::Shared(_, _) => given >= sheet.held[at] && sheet.beside[at] >= sheet.held[at],
        Up::Beyond(_, _) => given + sheet.beside[at] >= sheet.held[at],
        Up::Prepaid(_, _) => given >= sheet.beside[at],
    }
}

/// No claim is half done: over the whole chain what is held is what was taken, and no budget is over its limit.
pub open spec fn stands<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet) -> bool
    decreases level.depth,
{
    &&& 0 <= sheet.held[level.depth as int] <= level.limit
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && {
            &&& sheet.others[parent.depth as int] >= 0
            &&& tight(level, sheet, part(sheet, parent.depth as int), 0)
            &&& stands(parent, sheet)
        },
        None => true,
    }
}

/// The budgets above have given `more` than `level` counts yet.
pub open spec fn ahead<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet, more: int) -> bool {
    &&& 0 <= sheet.held[level.depth as int] <= level.limit
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && {
            &&& sheet.others[parent.depth as int] >= 0
            &&& tight(level, sheet, part(sheet, parent.depth as int), more)
            &&& stands(parent, sheet)
        },
        None => true,
    }
}

/// What anybody may see at any moment: nowhere less above than below, and no budget over its limit.
pub open spec fn covered<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet) -> bool
    decreases level.depth,
{
    &&& sheet.held[level.depth as int] <= level.limit
    &&& match above(level) {
        Some(parent) => parent.depth + 1 == level.depth && {
            &&& covers(level, sheet, part(sheet, parent.depth as int))
            &&& covered(parent, sheet)
        },
        None => true,
    }
}

/// Nothing below `depth` moved, and nothing of what others hold.
pub open spec fn only_above(depth: int, before: Sheet, after: Sheet) -> bool {
    &&& after.others == before.others
    &&& forall|at: int| at > depth ==> #[trigger] after.held[at] == before.held[at]
    &&& forall|at: int| at > depth ==> #[trigger] after.beside[at] == before.beside[at]
}

/// The two agree from the topmost budget down to `depth`.
pub open spec fn agree(depth: int, before: Sheet, after: Sheet) -> bool {
    &&& after.others == before.others
    &&& forall|at: int| at <= depth ==> #[trigger] after.held[at] == before.held[at]
    &&& forall|at: int| at <= depth ==> #[trigger] after.beside[at] == before.beside[at]
}

pub open spec fn passes<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, now: Sheet, least: int) -> bool {
    covered(level, now) && now.held[level.depth as int] >= least && only_above(level.depth as int, before, now)
}

/// Each sheet that was seen since `earlier` covers every budget, and shows at least `least` held at `level`.
pub open spec fn watched<C, T, E, L>(
    level: Level<C, T, E, L>, before: Sheet, earlier: Seq<Sheet>, later: Seq<Sheet>, least: int,
) -> bool {
    &&& earlier.len() <= later.len()
    &&& forall|i: int| 0 <= i < earlier.len() ==> #[trigger] later[i] == earlier[i]
    &&& forall|i: int| earlier.len() <= i < later.len() ==> passes(level, before, #[trigger] later[i], least)
}

pub open spec fn holds_more(before: Sheet, at: int, bytes: int) -> Sheet {
    Sheet { held: before.held.insert(at, before.held[at] + bytes), ..before }
}

pub open spec fn has_beside(before: Sheet, at: int, bytes: int) -> Sheet {
    Sheet { beside: before.beside.insert(at, bytes), ..before }
}

/// The step from `before` made `now`, and it was seen.
pub open spec fn stepped<B: Shown>(before: B, after: B, now: Sheet) -> bool {
    after.sheet() == now && after.seen() == before.seen().push(now)
}

pub open spec fn unmoved<B: Shown>(before: B, after: B) -> bool {
    after.sheet() == before.sheet() && after.seen() == before.seen()
}

pub proof fn same_above<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, after: Sheet)
    requires agree(level.depth as int, before, after),
    ensures stands(level, after) == stands(level, before), covered(level, after) == covered(level, before),
    decreases level.depth,
{
    if let Some(parent) = above(level) {
        if parent.depth + 1 == level.depth { same_above(parent, before, after); }
    }
}

pub proof fn at_rest_covers<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet)
    requires stands(level, sheet),
    ensures covered(level, sheet), ahead(level, sheet, 0),
    decreases level.depth,
{
    if let Some(parent) = above(level) { at_rest_covers(parent, sheet); }
}

pub proof fn ahead_covers<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet, more: int)
    requires ahead(level, sheet, more), more >= 0,
    ensures covered(level, sheet), more == 0 ==> stands(level, sheet),
{
    if let Some(parent) = above(level) { at_rest_covers(parent, sheet); }
}

/// One step that was seen.
pub proof fn one_step<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, now: Sheet, seen: Seq<Sheet>, least: int)
    requires passes(level, before, now, least),
    ensures watched(level, before, seen, seen.push(now), least),
{
}

pub proof fn then_watched<C, T, E, L>(
    level: Level<C, T, E, L>, first: Sheet, second: Sheet, one: Seq<Sheet>, two: Seq<Sheet>, three: Seq<Sheet>, least: int,
)
    requires
        watched(level, first, one, two, least), watched(level, second, two, three, least),
        only_above(level.depth as int, first, second),
    ensures watched(level, first, one, three, least),
{
    assert forall|i: int| 0 <= i < one.len() implies #[trigger] three[i] == one[i] by { assert(two[i] == one[i]); }
    assert forall|i: int| one.len() <= i < three.len() implies passes(level, first, #[trigger] three[i], least) by {
        if i < two.len() { assert(three[i] == two[i]); }
    }
}

/// What the parent does while `level` itself stays leaves `level` covered.
pub proof fn seen_from_below<C, T, E, L>(
    level: Level<C, T, E, L>, parent: Level<C, T, E, L>, before: Sheet, earlier: Seq<Sheet>, later: Seq<Sheet>, least: int,
)
    requires
        above(level) == Some(parent), parent.depth + 1 == level.depth,
        before.held[level.depth as int] <= level.limit,
        watched(parent, before, earlier, later, least),
        covers(level, before, least - before.others[parent.depth as int]),
    ensures watched(level, before, earlier, later, before.held[level.depth as int]),
{
    assert forall|i: int| earlier.len() <= i < later.len()
        implies passes(level, before, #[trigger] later[i], before.held[level.depth as int]) by {
        let now = later[i];
        assert(passes(parent, before, now, least));
        assert(now.held[level.depth as int] == before.held[level.depth as int]);
        assert(now.beside[level.depth as int] == before.beside[level.depth as int]);
    }
}

impl<'a, C, T, E, L, B: Shown> Ledger for Chain<'a, C, T, E, L, B> {
    open spec fn taken(&self) -> int { part(self.books.sheet(), self.level.depth as int) }
    open spec fn most(&self) -> int { self.level.limit - self.books.sheet().others[self.level.depth as int] }
    open spec fn stands(&self) -> bool {
        stands(*self.level, self.books.sheet()) && self.books.sheet().others[self.level.depth as int] >= 0
    }
}

}

/// A lease under its lock.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Leased: Amount + Sized {
    fn settled(&self) -> bool;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.amount()))]
    fn bytes(&self) -> usize;

    /// The work that it was paid for is done. Says no where the lease stays as it was paid.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(self).amount() == old(self).amount()))]
    fn settle(&mut self) -> bool;
}

/// What every budget of a chain holds, where other threads move it too.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Books<'a, R, C, T, E, L>: Shown + Sized {
    type Lease: Leased;

    /// Begins the work of the one holder that took `bytes` of `level`. All the rest is from others.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        final(self).seen() == old(self).seen(),
        final(self).sheet() == (Sheet {
            others: old(self).sheet().others.insert(level.depth as int, old(self).sheet().held[level.depth as int] - bytes),
            ..old(self).sheet()
        }),
    ))]
    fn work_for(&mut self, level: &Level<C, T, E, L>, bytes: usize);

    /// What the count of `level` shows now. It may be another number at once.
    fn shown(&self, level: &Level<C, T, E, L>) -> usize;

    /// Moves the count from `from` to `to`, or says what it shows where that is not `from`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires from <= to,
        ensures
            out is Ok ==> old(self).sheet().held[level.depth as int] <= from
                && stepped(*old(self), *final(self), holds_more(old(self).sheet(), level.depth as int, to - from)),
            out is Err ==> unmoved(*old(self), *final(self)),
    ))]
    fn raise(&mut self, level: &Level<C, T, E, L>, from: usize, to: usize) -> Result<(), usize>;

    /// Lowers the count by `bytes`, and gives what it showed before.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires bytes <= old(self).sheet().held[level.depth as int],
        ensures
            out >= old(self).sheet().held[level.depth as int],
            stepped(*old(self), *final(self), holds_more(old(self).sheet(), level.depth as int, -(bytes as int))),
    ))]
    fn lower(&mut self, level: &Level<C, T, E, L>, bytes: usize) -> usize;

    /// The refusal of `level` where its count shows `shown`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures unmoved(*old(self), *final(self))))]
    fn refused(&mut self, level: &Level<C, T, E, L>, bytes: usize, shown: usize) -> R;

    /// The refusal of a total that no count holds.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures unmoved(*old(self), *final(self))))]
    fn too_large(&mut self, level: &Level<C, T, E, L>, bytes: usize) -> R;

    /// The refusal of an overdraft that is not at its turn.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures unmoved(*old(self), *final(self))))]
    fn lent(&mut self, level: &Level<C, T, E, L>, bytes: usize) -> R;

    /// Takes `bytes` of what the databases share, or nothing.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out ==> stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] + bytes)),
        !out ==> unmoved(*old(self), *final(self)),
    ))]
    fn grant(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize) -> bool;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires bytes <= old(self).sheet().beside[level.depth as int],
        ensures stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] - bytes)),
    ))]
    fn give_share(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize);

    /// Holds `bytes` more beyond the parent, if it is the turn of this overdraft.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out ==> stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] + bytes)),
        !out ==> unmoved(*old(self), *final(self)),
    ))]
    fn hold(&mut self, level: &Level<C, T, E, L>, excess: &E, bytes: usize) -> bool;

    /// Of `bytes` that go back, those that were held beyond the parent. The excess ends first.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out <= bytes, out <= old(self).sheet().beside[level.depth as int],
        out < bytes ==> out == old(self).sheet().beside[level.depth as int],
        stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] - out)),
    ))]
    fn repay(&mut self, level: &Level<C, T, E, L>, excess: &E, bytes: usize) -> usize;

    /// The lease of `level`, which nobody else moves until it is let go.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        unmoved(*old(self), *final(self)), out.amount() == old(self).sheet().beside[level.depth as int],
    ))]
    fn lease_of(&mut self, level: &Level<C, T, E, L>, lease: &'a L) -> Self::Lease;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        final(lease).amount() == bytes,
        stepped(*old(self), *final(self), has_beside(old(self).sheet(), level.depth as int, bytes as int)),
    ))]
    fn set_lease(&mut self, level: &Level<C, T, E, L>, lease: &mut Self::Lease, bytes: usize);
}

/// How many levels stand above a budget under `parent`, or nothing where its chain is full.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Some(depth) ==> depth == parent.depth + 1 && depth < MOST_LEVELS,
    out is None ==> parent.up is TooDeep || parent.depth + 1 >= MOST_LEVELS,
))]
fn depth_under<C, T, E, L>(parent: &Level<C, T, E, L>) -> Option<usize> {
    match &parent.up {
        Up::TooDeep => None,
        _ => if parent.depth < MOST_LEVELS - 1 { Some(parent.depth + 1) } else { None },
    }
}

/// A budget of `limit` bytes under `up`. A chain that is full gets one that admits nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.depth < MOST_LEVELS,
    above(out) matches Some(parent) ==> parent.depth + 1 == out.depth,
    out.up == up && out.limit == limit || out.up is TooDeep && out.limit == 0,
))]
pub(super) fn level<C, T, E, L>(up: Up<C, T, E, L>, limit: usize, state: C) -> Level<C, T, E, L> {
    let depth = match &up {
        Up::Root | Up::TooDeep => Some(0),
        Up::Under(parent) => depth_under(&**parent),
        Up::Shared(parent, _) => depth_under(&**parent),
        Up::Beyond(parent, _) => depth_under(&**parent),
        Up::Prepaid(payer, _) => depth_under(&**payer),
    };
    match depth {
        Some(depth) => Level { up, limit, depth, state },
        None => Level { up: Up::TooDeep, limit: 0, depth: 0, state },
    }
}

/// Counts `bytes` at `level` itself where its limit has room.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok ==> old(books).sheet().held[level.depth as int] + bytes <= level.limit
        && stepped(*old(books), *final(books), holds_more(old(books).sheet(), level.depth as int, bytes as int)),
    out is Err ==> unmoved(*old(books), *final(books)),
))]
fn count<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut B, bytes: usize,
) -> Result<(), R> {
    let mut current = books.shown(level);
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(invariant unmoved(*old(books), *books)))]
    loop {
        let next = match admitted(current, bytes, level.limit) {
            Some(next) => next,
            None => return Err(books.refused(level, bytes, current)),
        };
        match books.raise(level, current, next) {
            Ok(()) => return Ok(()),
            Err(shown) => current = shown,
        }
    };
}

/// Takes `bytes` for `level` from what stands above it, and leaves `level` itself to count them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires stands(*level, old(books).sheet()),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int],
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        out is Ok ==> ahead(*level, final(books).sheet(), bytes as int),
        out is Err ==> stands(*level, final(books).sheet()),
    decreases level.depth, 1nat,
))]
fn take_above<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut B, bytes: usize,
) -> Result<(), R> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { at_rest_covers(*level, start); }
    match &level.up {
        Up::Root | Up::TooDeep => Ok(()),
        // Its lease was paid before, and `take_prepaid` moves it.
        Up::Prepaid(_, _) => Ok(()),
        Up::Under(parent) => {
            let parent = &**parent;
            let out = take_at(parent, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { seen_from_below(*level, *parent, start, first, books.seen(), start.held[parent.depth as int]); }
            out
        }
        Up::Shared(parent, share) => {
            let parent = &**parent;
            if !books.grant(level, share, bytes) {
                let shown = books.shown(level);
                return Err(books.refused(level, bytes, shown));
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost granted = books.sheet(); let ghost second = books.seen(); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                same_above(*parent, start, granted);
                at_rest_covers(*parent, granted);
                one_step(*level, start, granted, first, own);
            }
            let out = take_at(parent, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost asked = books.sheet(); let ghost third = books.seen(); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                seen_from_below(*level, *parent, granted, second, third, granted.held[parent.depth as int]);
                then_watched(*level, start, granted, first, second, third, own);
            }
            if out.is_err() {
                books.give_share(level, share, bytes);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let last = books.sheet();
                    same_above(*parent, asked, last);
                    at_rest_covers(*level, last);
                    one_step(*level, asked, last, third, own);
                    then_watched(*level, start, asked, first, third, books.seen(), own);
                }
            }
            out
        }
        Up::Beyond(parent, excess) => {
            let parent = &**parent;
            let out: Result<(), R> = take_at(parent, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost asked = books.sheet(); let ghost second = books.seen(); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { seen_from_below(*level, *parent, start, first, second, start.held[parent.depth as int]); }
            if out.is_ok() { return Ok(()); }
            if !books.hold(level, excess, bytes) { return Err(books.lent(level, bytes)); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let last = books.sheet();
                same_above(*parent, asked, last);
                ahead_covers(*level, last, bytes as int);
                one_step(*level, asked, last, second, own);
                then_watched(*level, start, asked, first, second, books.seen(), own);
            }
            Ok(())
        }
    }
}

/// Gives back to what stands above `level` the `bytes` that `level` does not count.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires ahead(*level, old(books).sheet(), bytes as int), !(level.up is Prepaid),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int],
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        stands(*level, final(books).sheet()),
    decreases level.depth, 1nat,
))]
fn give_above<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(level: &'a Level<C, T, E, L>, books: &mut B, bytes: usize) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    match &level.up {
        Up::Root | Up::TooDeep | Up::Prepaid(_, _) => {}
        Up::Under(parent) => {
            let parent = &**parent;
            give_at(parent, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { seen_from_below(*level, *parent, start, first, books.seen(), start.held[parent.depth as int] - bytes); }
        }
        Up::Shared(parent, share) => {
            let parent = &**parent;
            give_at(parent, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost given = books.sheet(); let ghost second = books.seen(); }
            books.give_share(level, share, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let last = books.sheet();
                seen_from_below(*level, *parent, start, first, second, start.held[parent.depth as int] - bytes);
                same_above(*parent, given, last);
                at_rest_covers(*level, last);
                one_step(*level, given, last, second, own);
                then_watched(*level, start, given, first, second, books.seen(), own);
            }
        }
        Up::Beyond(parent, excess) => {
            let parent = &**parent;
            let repaid = books.repay(level, excess, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost ended = books.sheet(); let ghost second = books.seen(); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                same_above(*parent, start, ended);
                ahead_covers(*level, ended, bytes - repaid);
                one_step(*level, start, ended, first, own);
            }
            give_at(parent, books, bytes - repaid);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                seen_from_below(*level, *parent, ended, second, books.seen(), ended.held[parent.depth as int] - (bytes - repaid));
                then_watched(*level, start, ended, first, second, books.seen(), own);
            }
        }
    }
}

/// Takes `bytes` of a budget that was paid for before. A settled lease takes them from the payer first.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires stands(*level, old(books).sheet()), level.up == Up::Prepaid(*payer, *lease),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int]
            == old(books).sheet().held[level.depth as int] + if out is Ok { bytes as int } else { 0 },
        final(books).sheet().beside[level.depth as int] == old(books).sheet().beside[level.depth as int]
            || out is Ok && final(books).sheet().beside[level.depth as int] == old(books).sheet().beside[level.depth as int] + bytes,
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        stands(*level, final(books).sheet()),
    decreases level.depth, 1nat,
))]
fn take_prepaid<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, payer: &'a Arc<Level<C, T, E, L>>, lease: &'a L, books: &mut B, bytes: usize,
) -> Result<(), R> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    let payer = &**payer;
    let mut paid = books.lease_of(level, lease);
    if !paid.settled() {
        let out = count(level, books, bytes);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if out is Ok {
                let last = books.sheet();
                same_above(*payer, start, last);
                at_rest_covers(*level, last);
                one_step(*level, start, last, first, own);
            }
        }
        return out;
    }
    let shown = books.shown(level);
    if admitted(shown, bytes, level.limit).is_none() { return Err(books.refused(level, bytes, shown)); }
    let before = paid.bytes();
    let after = match before.checked_add(bytes) { Some(after) => after, None => return Err(books.too_large(level, bytes)) };
    let above = take_at(payer, books, bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost asked = books.sheet(); let ghost second = books.seen(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { seen_from_below(*level, *payer, start, first, second, start.held[payer.depth as int]); }
    match above { Ok(()) => {} Err(refusal) => return Err(refusal) }
    books.set_lease(level, &mut paid, after);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost leased = books.sheet(); let ghost third = books.seen(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        same_above(*payer, asked, leased);
        at_rest_covers(*level, leased);
        one_step(*level, asked, leased, second, own);
        then_watched(*level, start, asked, first, second, third, own);
    }
    match count(level, books, bytes) {
        Ok(()) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let last = books.sheet();
                same_above(*payer, leased, last);
                at_rest_covers(*level, last);
                one_step(*level, leased, last, third, own);
                then_watched(*level, start, leased, first, third, books.seen(), own);
            }
            Ok(())
        }
        Err(refusal) => {
            shrink(level, payer, books, &mut paid, before);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { then_watched(*level, start, leased, first, third, books.seen(), own); }
            Err(refusal)
        }
    }
}

/// Lowers the lease of `level` to `bytes`, and then gives the rest back to the payer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires
        stands(*level, old(books).sheet()), level.up is Prepaid, above(*level) == Some(*payer),
        old(paid).amount() == old(books).sheet().beside[level.depth as int], bytes <= old(paid).amount(),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int],
        final(books).sheet().beside[level.depth as int] == bytes,
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        stands(*level, final(books).sheet()),
    decreases level.depth, 0nat,
))]
fn shrink<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, payer: &'a Level<C, T, E, L>, books: &mut B, paid: &mut B::Lease, bytes: usize,
) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    let rest = paid.bytes() - bytes;
    books.set_lease(level, paid, bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost leased = books.sheet(); let ghost second = books.seen(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        same_above(*payer, start, leased);
        at_rest_covers(*payer, leased);
        one_step(*level, start, leased, first, own);
    }
    give_at(payer, books, rest);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        seen_from_below(*level, *payer, leased, second, books.seen(), leased.held[payer.depth as int] - rest);
        then_watched(*level, start, leased, first, second, books.seen(), own);
    }
}

/// Takes `bytes` of `level` and of every budget above it, or of none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires stands(*level, old(books).sheet()),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int]
            == old(books).sheet().held[level.depth as int] + if out is Ok { bytes as int } else { 0 },
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        stands(*level, final(books).sheet()),
    decreases level.depth, 2nat,
))]
pub(super) fn take_at<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut B, bytes: usize,
) -> Result<(), R> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    match &level.up {
        Up::Prepaid(payer, lease) => return take_prepaid(level, payer, lease, books, bytes),
        // Its own limit answers first, so that an erase that is too large never asks for the turn.
        Up::Beyond(_, _) => {
            let shown = books.shown(level);
            if admitted(shown, bytes, level.limit).is_none() { return Err(books.refused(level, bytes, shown)); }
        }
        _ => {}
    }
    match take_above(level, books, bytes) { Ok(()) => {} Err(refusal) => return Err(refusal) }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost given = books.sheet(); let ghost second = books.seen(); }
    match count(level, books, bytes) {
        Ok(()) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let last = books.sheet();
                if let Some(parent) = above(*level) { same_above(parent, given, last); }
                assert(stands(*level, last));
                at_rest_covers(*level, last);
                one_step(*level, given, last, second, own);
                then_watched(*level, start, given, first, second, books.seen(), own);
            }
            Ok(())
        }
        Err(refusal) => {
            give_above(level, books, bytes);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { then_watched(*level, start, given, first, second, books.seen(), own); }
            Err(refusal)
        }
    }
}

/// Gives back `bytes` that the holder of `level` took, to `level` and to every budget above it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires
        stands(*level, old(books).sheet()), old(books).sheet().others[level.depth as int] >= 0,
        bytes <= part(old(books).sheet(), level.depth as int),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int] - bytes,
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(),
            old(books).sheet().held[level.depth as int] - bytes),
        stands(*level, final(books).sheet()),
    decreases level.depth, 2nat,
))]
pub(super) fn give_at<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut B, bytes: usize,
) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    if let Up::Prepaid(payer, lease) = &level.up {
        let payer = &**payer;
        let mut paid = books.lease_of(level, lease);
        let before = books.lower(level, bytes);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost lowered = books.sheet(); let ghost second = books.seen(); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            same_above(*payer, start, lowered);
            at_rest_covers(*level, lowered);
            one_step(*level, start, lowered, first, own - bytes);
        }
        let left = before - bytes;
        if paid.settled() && left < paid.bytes() {
            shrink(level, payer, books, &mut paid, left);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { then_watched(*level, start, lowered, first, second, books.seen(), own - bytes); }
        }
        return;
    }
    let _ = books.lower(level, bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost lowered = books.sheet(); let ghost second = books.seen(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if let Some(parent) = above(*level) { same_above(parent, start, lowered); }
        assert(ahead(*level, lowered, bytes as int));
        ahead_covers(*level, lowered, bytes as int);
        one_step(*level, start, lowered, first, own - bytes);
    }
    give_above(level, books, bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { then_watched(*level, start, lowered, first, second, books.seen(), own - bytes); }
}

/// Settles the lease of `level`: what it paid for and `level` does not hold goes back to the payer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires stands(*level, old(books).sheet()),
    ensures
        only_above(level.depth as int, old(books).sheet(), final(books).sheet()),
        final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int],
        watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int]),
        stands(*level, final(books).sheet()),
))]
pub(super) fn settle_at<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(level: &'a Level<C, T, E, L>, books: &mut B) {
    if let Up::Prepaid(payer, lease) = &level.up {
        let mut paid = books.lease_of(level, lease);
        if !paid.settle() { return; }
        let shown = books.shown(level);
        if shown < paid.bytes() { shrink(level, &**payer, books, &mut paid, shown); }
    }
}

/// The account of one reservation: its budget, and every budget above it.
pub struct Chain<'a, C, T, E, L, B> {
    pub(super) level: &'a Level<C, T, E, L>,
    pub(super) books: B,
}

/// The account of a reservation that holds `bytes` of `level`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires stands(*level, books.sheet()), bytes <= books.sheet().held[level.depth as int],
    ensures
        out.stands(), out.taken() == bytes, *out.level == *level,
        out.books.sheet().held == books.sheet().held,
))]
pub(super) fn account<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: B, bytes: usize,
) -> Chain<'a, C, T, E, L, B> {
    let mut books = books;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost start = books.sheet(); }
    books.work_for(level, bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { others_below_do_not_matter(*level, start, books.sheet()); }
    Chain { level, books }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Who holds what of a budget itself says nothing of the budgets above it.
pub proof fn others_below_do_not_matter<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, after: Sheet)
    requires
        stands(level, before), after.held == before.held, after.beside == before.beside,
        forall|at: int| at < level.depth ==> #[trigger] after.others[at] == before.others[at],
    ensures stands(level, after),
    decreases level.depth,
{
    if let Some(parent) = above(level) { others_below_do_not_matter(parent, before, after); }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a, R, C, T, E, L, B: Books<'a, R, C, T, E, L>> Account<R> for Chain<'a, C, T, E, L, B> {
    fn take(&mut self, bytes: usize) -> Result<(), R> { take_at(self.level, &mut self.books, bytes) }
    fn give_back(&mut self, bytes: usize) { give_at::<R, C, T, E, L, B>(self.level, &mut self.books, bytes); }
    fn refuse(&mut self, bytes: usize) -> R { self.books.too_large(self.level, bytes) }
}
