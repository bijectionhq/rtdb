//! A budget, the one kind that it has, and what a claim does to it and to every budget above it.
//!
//! Each budget stands under at most one other. A claim is taken from the topmost one first and counted at the budget itself last.
//! What goes back leaves in the other order. So whoever looks in between sees more held above than below, never less.
//! [`take_at`] and [`give_at`] call themselves for the budget above, and no chain has more than [`MOST_LEVELS`].
//!
//! `verification/verus/budget_level` proves that over a whole chain what is held is what was taken, after every claim, refusal
//! and return, and that no budget passes its limit, for every walk whose counter observations fit its opening sheet.
//! Recursion follows the immutable parent links even when an observation disagrees with that sheet.
//! [`CounterIo`] performs the operations. [`Journal`] records the replies and the exact conditions on those observations.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::held::{Account, admitted};
#[cfg(verus_keep_ghost)]
use super::held::Ledger;

/// The most budgets of one chain. The code opens about twelve, and a claim calls itself once for each.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MOST_LEVELS: usize = 32;

/// A reclaimable region's charge to its payer.
/// Once settled, it follows the region's live reservations instead of its original grant.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Funding {
    pub(super) bytes: usize,
    settled: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Funding {
    pub closed spec fn state(self) -> (bool, usize) { (self.settled, self.bytes) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Funding {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.state() == (false, bytes)))]
    pub(super) fn prepaid(bytes: usize) -> Self { Self { bytes, settled: false } }

    /// Reading the charge never reopens a settled grant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == final(self).state(),
        out == (old(self).state().0 || settle, old(self).state().1),
    ))]
    pub(super) fn inspect(&mut self, settle: bool) -> (bool, usize) {
        if settle { self.settled = true; }
        (self.settled, self.bytes)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).state() == (old(self).state().0, bytes),
    ))]
    pub(super) fn record(&mut self, bytes: usize) { self.bytes = bytes; }
}

/// A fixed grant has no writable guard.
/// Both stages of a reclaimable grant retain its lock through the change to the live count.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Opened<G> {
    Fixed,
    Prepaid(G),
    Settled(G),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == state.1,
    state.0 ==> out.0 == Opened::Settled(guard),
    !state.0 ==> out.0 == Opened::Prepaid(guard),
))]
pub(super) fn opened_funding<G>(guard: G, state: (bool, usize)) -> (Opened<G>, usize) {
    let access = if state.0 { Opened::Settled(guard) } else { Opened::Prepaid(guard) };
    (access, state.1)
}

/// What stands above a budget, and so its kind.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Level<C, T, E, L> {
    pub up: Up<C, T, E, L>,
    pub limit: usize,
    /// How many budgets stand above this one.
    pub depth: usize,
    pub state: C,
}

/// Why a claim was refused, and which budget refused it.
pub enum Denied<'a, C, T, E, L> {
    /// The budget itself, or its share, had no room when its count showed `shown`.
    Full { level: &'a Level<C, T, E, L>, bytes: usize, shown: usize },
    /// No count holds the sum.
    TooLarge { level: &'a Level<C, T, E, L>, bytes: usize },
    /// Another overdraft of the node holds the turn beyond the parent.
    Lent { level: &'a Level<C, T, E, L>, bytes: usize },
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the budgets of one chain hold, each at its depth.
pub ghost struct Sheet {
    pub held: Map<int, int>,
    /// What a budget took beside its parent: its share, its excess, or its lease.
    pub beside: Map<int, int>,
    /// Of what a budget holds, the part that others took than the one budget below it, or the one reservation on it.
    pub others: Map<int, int>,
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
        Up::Beyond(_, _) => given >= 0 && sheet.beside[at] >= 0 && given + sheet.beside[at] >= sheet.held[at],
        Up::Prepaid(_, _) => 0 <= sheet.beside[at] <= given,
    }
}

/// No claim is half done: over the whole chain what is held is what was taken, and no budget is over its limit.
#[verifier::opaque]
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
#[verifier::opaque]
pub open spec fn covered<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet) -> bool
    decreases level.depth,
{
    &&& 0 <= sheet.held[level.depth as int] <= level.limit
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
pub open spec fn stepped<B>(before: Journal<B>, after: Journal<B>, now: Sheet) -> bool {
    after.sheet() == now && after.seen() == before.seen().push(now)
}

pub open spec fn unmoved<B>(before: Journal<B>, after: Journal<B>) -> bool {
    after.sheet() == before.sheet() && after.seen() == before.seen()
}

/// A failed exchange can race with a release.
/// The refusal must justify the requested size against the count it reports, even if the current count has changed.
pub open spec fn no_room<'a, C, T, E, L>(
    level: Level<C, T, E, L>, bytes: usize, why: Denied<'a, C, T, E, L>,
) -> bool {
    match why {
        Denied::Full { level: at, bytes: requested, shown } =>
            *at == level && requested == bytes && shown + bytes > level.limit,
        Denied::TooLarge { .. } | Denied::Lent { .. } => false,
    }
}

/// Number of counters updated by one admission through ordinary and shared levels.
/// A share charges a second counter. Overdrafts and prepayments have no fixed cost.
#[verifier::opaque]
pub open spec fn counters<C, T, E, L>(level: Level<C, T, E, L>) -> int
    decreases level.depth,
{
    match level.up {
        Up::Root | Up::TooDeep => 1,
        Up::Under(parent) | Up::Shared(parent, _) => {
            if parent.depth + 1 == level.depth {
                let above = counters(*parent);
                if above > 0 { above + if level.up is Shared { 2int } else { 1int } } else { 0 }
            } else { 0 }
        },
        Up::Beyond(_, _) | Up::Prepaid(_, _) => 0,
    }
}

/// Every counter reached before the refusing one was charged and then refunded.
/// A share is taken before the parent, but a level's own counter is taken after it.
#[verifier::opaque]
pub open spec fn rolled_back<'a, C, T, E, L>(
    level: Level<C, T, E, L>, bytes: usize, why: Denied<'a, C, T, E, L>, changes: int,
) -> bool
    decreases level.depth,
{
    ||| no_room(level, bytes, why) && changes == 2 * (counters(level) - 1)
    ||| match level.up {
        Up::Under(parent) => parent.depth + 1 == level.depth && rolled_back(*parent, bytes, why, changes),
        Up::Shared(parent, _) => {
            ||| changes == 0 && match why {
                Denied::Full { level: at, bytes: requested, .. } => *at == level && requested == bytes,
                Denied::TooLarge { .. } | Denied::Lent { .. } => false,
            }
            ||| parent.depth + 1 == level.depth && rolled_back(*parent, bytes, why, changes - 2)
        },
        Up::Root | Up::TooDeep | Up::Beyond(_, _) | Up::Prepaid(_, _) => false,
    }
}

pub proof fn same_above<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, after: Sheet)
    requires agree(level.depth as int, before, after),
    ensures stands(level, after) == stands(level, before), covered(level, after) == covered(level, before),
    decreases level.depth,
{
    reveal(stands);
    reveal(covered);
    if let Some(parent) = above(level) {
        if parent.depth + 1 == level.depth { same_above(parent, before, after); }
    }
}

pub proof fn at_rest_covers<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet)
    requires stands(level, sheet),
    ensures covered(level, sheet), ahead(level, sheet, 0),
    decreases level.depth,
{
    reveal(stands);
    reveal(covered);
    if let Some(parent) = above(level) { at_rest_covers(parent, sheet); }
}

pub proof fn ahead_covers<C, T, E, L>(level: Level<C, T, E, L>, sheet: Sheet, more: int)
    requires ahead(level, sheet, more), more >= 0,
    ensures covered(level, sheet), more == 0 ==> stands(level, sheet),
{
    reveal(stands);
    reveal(covered);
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
        0 <= before.held[level.depth as int] <= level.limit,
        watched(parent, before, earlier, later, least),
        covers(level, before, least - before.others[parent.depth as int]),
    ensures watched(level, before, earlier, later, before.held[level.depth as int]),
{
    assert forall|i: int| earlier.len() <= i < later.len()
        implies passes(level, before, #[trigger] later[i], before.held[level.depth as int]) by {
        reveal(covered);
        let now = later[i];
        assert(passes(parent, before, now, least));
        assert(now.held[level.depth as int] == before.held[level.depth as int]);
        assert(now.beside[level.depth as int] == before.beside[level.depth as int]);
    }
}

impl<'a, C, T, E, L, B> Ledger<Denied<'a, C, T, E, L>> for Chain<'a, C, T, E, L, B> {
    open spec fn overflow(&self, bytes: usize) -> Denied<'a, C, T, E, L> {
        Denied::TooLarge { level: self.level, bytes }
    }
    open spec fn consistent(&self) -> bool { self.books.consistent() }
    open spec fn taken(&self) -> int { self.books.sheet().held[self.level.depth as int] - self.others@ }
    open spec fn most(&self) -> int { self.level.limit - self.others@ }
    open spec fn stands(&self) -> bool {
        stands(*self.level, self.books.sheet()) && self.others@ >= 0
    }
}

}

/// The physical counter operations. The chain accepts arbitrary replies from this port.
/// Only the journal below may change the accounting history.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait CounterIo<'a, C, T, E, L>: Sized {
    type Lease;

    fn shown(&self, level: &Level<C, T, E, L>) -> usize;
    fn raise(&mut self, level: &Level<C, T, E, L>, from: usize, to: usize) -> Result<(), usize>;
    fn lower(&mut self, level: &Level<C, T, E, L>, bytes: usize) -> usize;
    fn grant(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize) -> bool;
    fn give_share(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize);
    fn hold(&mut self, level: &'a Level<C, T, E, L>, excess: &E, bytes: usize) -> Result<(), Denied<'a, C, T, E, L>>;
    fn repay(&mut self, level: &Level<C, T, E, L>, excess: &E, bytes: usize) -> usize;
    fn lease_of(&mut self, level: &Level<C, T, E, L>, lease: &'a L, settle: bool) -> (Opened<Self::Lease>, usize);
    fn set_lease(&mut self, level: &Level<C, T, E, L>, lease: &mut Self::Lease, bytes: usize);
}

/// A walk records the contribution of its holders to the concurrent counter total.
/// A successful exchange and a subtraction must see at least that contribution.
/// Excess repayment and lease inspection must agree with the corresponding locked balance.
/// Once a reading contradicts the opening sheet, no later reading can repair the history.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Journal<B> {
    pub io: B,
    #[cfg(verus_keep_ghost)]
    pub current: Ghost<Sheet>,
    #[cfg(verus_keep_ghost)]
    pub history: Ghost<Seq<Sheet>>,
    #[cfg(verus_keep_ghost)]
    pub agrees: Ghost<bool>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<B> Journal<B> {
    pub open spec fn sheet(&self) -> Sheet { self.current@ }
    pub open spec fn seen(&self) -> Seq<Sheet> { self.history@ }
    pub open spec fn consistent(&self) -> bool { self.agrees@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<B> Journal<B> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.io == io, out.sheet() == opening@, out.seen().len() == 0, out.consistent(),
    ))]
    pub(super) fn start(io: B, #[cfg(verus_keep_ghost)] opening: Ghost<Sheet>) -> Self {
        Self {
            io,
            #[cfg(verus_keep_ghost)]
            current: opening,
            #[cfg(verus_keep_ghost)]
            history: verus_exec_expr!(Ghost(Seq::empty())),
            #[cfg(verus_keep_ghost)]
            agrees: verus_exec_expr!(Ghost(true)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == (old(self).consistent() && (out is Err || old(self).sheet().held[level.depth as int] <= from)),
        out is Ok ==> stepped(*old(self), *final(self), holds_more(old(self).sheet(), level.depth as int, to - from)),
        out is Err ==> unmoved(*old(self), *final(self)),
    ))]
    fn raise<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, from: usize, to: usize) -> Result<(), usize>
    where B: CounterIo<'a, C, T, E, L> {
        self.io.raise(level, from, to)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = level.depth as int;
            self.agrees = Ghost(self.consistent() && self.sheet().held[at] <= from);
            let next = holds_more(self.sheet(), at, to - from);
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
        Ok(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == (old(self).consistent() && out >= old(self).sheet().held[level.depth as int]),
        stepped(*old(self), *final(self), holds_more(old(self).sheet(), level.depth as int, -(bytes as int))),
    ))]
    fn lower<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, bytes: usize) -> usize
    where B: CounterIo<'a, C, T, E, L> {
        let before = self.io.lower(level, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = level.depth as int;
            self.agrees = Ghost(self.consistent() && before >= self.sheet().held[at]);
            let next = holds_more(self.sheet(), at, -(bytes as int));
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
        before
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == old(self).consistent(),
        out ==> stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] + bytes)),
        !out ==> unmoved(*old(self), *final(self)),
    ))]
    fn grant<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize) -> bool
    where B: CounterIo<'a, C, T, E, L> {
        let granted = self.io.grant(level, share, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            if granted {
                let at = level.depth as int;
                let next = has_beside(self.sheet(), at, self.sheet().beside[at] + bytes);
                self.current = Ghost(next);
                self.history = Ghost(self.seen().push(next));
            }
        }
        granted
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).consistent() == old(self).consistent(),
        stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] - bytes)),
    ))]
    fn give_share<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, share: &T, bytes: usize)
    where B: CounterIo<'a, C, T, E, L> {
        self.io.give_share(level, share, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = level.depth as int;
            let next = has_beside(self.sheet(), at, self.sheet().beside[at] - bytes);
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == old(self).consistent(),
        out is Ok ==> stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] + bytes)),
        out is Err ==> unmoved(*old(self), *final(self)),
    ))]
    fn hold<'a, C, T, E, L>(&mut self, level: &'a Level<C, T, E, L>, excess: &E, bytes: usize) -> Result<(), Denied<'a, C, T, E, L>>
    where B: CounterIo<'a, C, T, E, L> {
        self.io.hold(level, excess, bytes)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = level.depth as int;
            let held = self.sheet().beside[at] + bytes;
            let next = has_beside(self.sheet(), at, held);
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
        Ok(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == (old(self).consistent() && out <= bytes
            && out <= old(self).sheet().beside[level.depth as int]
            && (out == bytes || out == old(self).sheet().beside[level.depth as int])),
        stepped(*old(self), *final(self),
            has_beside(old(self).sheet(), level.depth as int, old(self).sheet().beside[level.depth as int] - out)),
    ))]
    fn repay<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, excess: &E, bytes: usize) -> usize
    where B: CounterIo<'a, C, T, E, L> {
        let paid = self.io.repay(level, excess, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = level.depth as int;
            let balance = self.sheet().beside[at];
            self.agrees = Ghost(self.consistent() && paid <= bytes && paid <= balance && (paid == bytes || paid == balance));
            let next = has_beside(self.sheet(), at, balance - paid);
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
        paid
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).consistent() == (old(self).consistent() && out.1 == old(self).sheet().beside[level.depth as int]),
        unmoved(*old(self), *final(self)),
    ))]
    fn lease_of<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, lease: &'a L, settle: bool) -> (Opened<B::Lease>, usize)
    where B: CounterIo<'a, C, T, E, L> {
        let opened = self.io.lease_of(level, lease, settle);
        #[cfg(verus_keep_ghost)]
        proof! { self.agrees = Ghost(self.consistent() && opened.1 == self.sheet().beside[level.depth as int]); }
        opened
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).consistent() == old(self).consistent(),
        stepped(*old(self), *final(self), has_beside(old(self).sheet(), level.depth as int, bytes as int)),
    ))]
    fn set_lease<'a, C, T, E, L>(&mut self, level: &Level<C, T, E, L>, lease: &mut B::Lease, bytes: usize)
    where B: CounterIo<'a, C, T, E, L> {
        self.io.set_lease(level, lease, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = has_beside(self.sheet(), level.depth as int, bytes as int);
            self.current = Ghost(next);
            self.history = Ghost(self.seen().push(next));
        }
    }
}

/// How many levels stand above a budget under `parent`, or nothing where its chain is full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(depth) ==> depth == parent.depth + 1 && depth < MOST_LEVELS,
    (out is None) == (parent.up is TooDeep || parent.depth + 1 >= MOST_LEVELS),
))]
fn depth_under<C, T, E, L>(parent: &Level<C, T, E, L>) -> Option<usize> {
    match &parent.up {
        Up::TooDeep => None,
        _ => if parent.depth < MOST_LEVELS - 1 { Some(parent.depth + 1) } else { None },
    }
}

/// A budget of `limit` bytes under `up`. A chain that is full gets one that admits nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.state == state,
    out.depth < MOST_LEVELS,
    above(out) matches Some(parent) ==> parent.depth + 1 == out.depth,
    match up {
        Up::Root | Up::TooDeep => out.up == up && out.limit == limit && out.depth == 0,
        Up::Under(parent) | Up::Shared(parent, _) | Up::Beyond(parent, _) | Up::Prepaid(parent, _) => {
            if parent.up is TooDeep || parent.depth + 1 >= MOST_LEVELS {
                out.up is TooDeep && out.limit == 0 && out.depth == 0
            } else {
                out.up == up && out.limit == limit && out.depth == parent.depth + 1
            }
        },
    },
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

/// A failed limit check reports the exact reading used to decide the exchange.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    shown + bytes <= level.limit ==> out == Ok((shown + bytes) as usize),
    shown + bytes > level.limit ==> out == Err(Denied::Full { level, bytes, shown }),
))]
fn raise_target<C, T, E, L>(
    level: &Level<C, T, E, L>, shown: usize, bytes: usize,
) -> Result<usize, Denied<'_, C, T, E, L>> {
    match admitted(shown, bytes, level.limit) {
        Some(next) => Ok(next),
        None => Err(Denied::Full { level, bytes, shown }),
    }
}

/// Counts `bytes` at `level` itself where its limit has room.
/// The first observation can already be stale when the exchange starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    final(books).consistent() ==> old(books).consistent(),
    final(books).consistent() && out is Ok ==> old(books).sheet().held[level.depth as int] + bytes <= level.limit,
    out is Ok ==> stepped(*old(books), *final(books), holds_more(old(books).sheet(), level.depth as int, bytes as int)),
    out is Err ==> unmoved(*old(books), *final(books)) && final(books).consistent() == old(books).consistent(),
    out matches Err(why) ==> no_room(*level, bytes, why),
    observed + bytes > level.limit ==> out == Err(Denied::Full { level, bytes, shown: observed }),
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
pub(super) fn count<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut Journal<B>, observed: usize, bytes: usize,
) -> Result<(), Denied<'a, C, T, E, L>> {
    let mut current = observed;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        books.consistent() == old(books).consistent(),
        unmoved(*old(books), *books),
        observed + bytes > level.limit ==> current == observed,
    ))]
    loop {
        let next = match raise_target(level, current, bytes) {
            Ok(next) => next,
            Err(denied) => return Err(denied),
        };
        match books.raise(level, current, next) {
            Ok(()) => return Ok(()),
            Err(shown) => current = shown,
        }
    }
}

/// Takes `bytes` for `level` from what stands above it, and leaves `level` itself to count them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(books).consistent() ==> stands(*level, old(books).sheet()),
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int]
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& out is Ok ==> ahead(*level, final(books).sheet(), bytes as int)
            &&& out is Err ==> stands(*level, final(books).sheet())
            &&& above(*level) is None ==> out is Ok && unmoved(*old(books), *final(books))
            &&& counters(*level) > 0 ==> match out {
                Ok(()) => final(books).seen().len() == old(books).seen().len() + counters(*level) - 1,
                Err(why) => rolled_back(*level, bytes, why, final(books).seen().len() - old(books).seen().len()),
            }
        },
    decreases *level, 1nat,
))]
fn take_above<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut Journal<B>, bytes: usize,
) -> Result<(), Denied<'a, C, T, E, L>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(stands);
        reveal(covered);
        reveal(counters);
        reveal(rolled_back);
        if books.consistent() { at_rest_covers(*level, start); }
    }
    match &level.up {
        Up::Root | Up::TooDeep => Ok(()),
        // Its lease was paid before, and `take_prepaid` moves it.
        Up::Prepaid(_, _) => Ok(()),
        Up::Under(parent) => {
            let parent = &**parent;
            let out = take_at(parent, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { seen_from_below(*level, *parent, start, first, books.seen(), start.held[parent.depth as int]); } }
            out
        }
        Up::Shared(parent, share) => {
            let parent = &**parent;
            if !books.grant(level, share, bytes) {
                let shown = books.io.shown(level);
                return Err(Denied::Full { level, bytes, shown });
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost granted = books.sheet(); let ghost second = books.seen(); }
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    same_above(*parent, start, granted);
                    at_rest_covers(*parent, granted);
                    one_step(*level, start, granted, first, own);
                }
            }
            let out = take_at(parent, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost asked = books.sheet(); let ghost third = books.seen(); }
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    seen_from_below(*level, *parent, granted, second, third, granted.held[parent.depth as int]);
                    then_watched(*level, start, granted, first, second, third, own);
                }
            }
            if out.is_err() {
                books.give_share(level, share, bytes);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if books.consistent() {
                        let last = books.sheet();
                        same_above(*parent, asked, last);
                        at_rest_covers(*level, last);
                        one_step(*level, asked, last, third, own);
                        then_watched(*level, start, asked, first, third, books.seen(), own);
                    }
                }
            }
            out
        }
        Up::Beyond(parent, excess) => {
            let parent = &**parent;
            let out = take_at(parent, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost asked = books.sheet(); let ghost second = books.seen(); }
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { seen_from_below(*level, *parent, start, first, second, start.held[parent.depth as int]); } }
            if out.is_ok() { return Ok(()); }
            if let Err(denied) = books.hold(level, excess, bytes) { return Err(denied); }
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    let last = books.sheet();
                    same_above(*parent, asked, last);
                    ahead_covers(*level, last, bytes as int);
                    one_step(*level, asked, last, second, own);
                    then_watched(*level, start, asked, first, second, books.seen(), own);
                }
            }
            Ok(())
        }
    }
}

/// Gives back to what stands above `level` the `bytes` that `level` does not count.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(books).consistent() ==> ahead(*level, old(books).sheet(), bytes as int), !(level.up is Prepaid),
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& above(*level) is None ==> unmoved(*old(books), *final(books))
            &&& counters(*level) > 0 ==> final(books).seen().len() == old(books).seen().len() + counters(*level) - 1
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int]
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& stands(*level, final(books).sheet())
        },
    decreases *level, 1nat,
))]
fn give_above<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(level: &'a Level<C, T, E, L>, books: &mut Journal<B>, bytes: usize) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(stands); reveal(counters); }
    match &level.up {
        Up::Root | Up::TooDeep | Up::Prepaid(_, _) => {}
        Up::Under(parent) => {
            let parent = &**parent;
            give_at(parent, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { seen_from_below(*level, *parent, start, first, books.seen(), start.held[parent.depth as int] - bytes); } }
        }
        Up::Shared(parent, share) => {
            let parent = &**parent;
            give_at(parent, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost given = books.sheet(); let ghost second = books.seen(); }
            books.give_share(level, share, bytes);
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    let last = books.sheet();
                    seen_from_below(*level, *parent, start, first, second, start.held[parent.depth as int] - bytes);
                    same_above(*parent, given, last);
                    at_rest_covers(*level, last);
                    one_step(*level, given, last, second, own);
                    then_watched(*level, start, given, first, second, books.seen(), own);
                }
            }
        }
        Up::Beyond(parent, excess) => {
            let parent = &**parent;
            let repaid = books.repay(level, excess, bytes);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost ended = books.sheet(); let ghost second = books.seen(); }
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    same_above(*parent, start, ended);
                    ahead_covers(*level, ended, bytes - repaid);
                    one_step(*level, start, ended, first, own);
                }
            }
            give_at(parent, books, remaining(bytes, repaid));
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    seen_from_below(*level, *parent, ended, second, books.seen(), ended.held[parent.depth as int] - (bytes - repaid));
                    then_watched(*level, start, ended, first, second, books.seen(), own);
                }
            }
        }
    }
}

/// Check the local limit before asking the payer, even when the lease would also overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    shown + bytes > level.limit ==> out == Err(Denied::Full { level, bytes, shown }),
    shown + bytes <= level.limit && before + bytes > usize::MAX ==> out == Err(Denied::TooLarge { level, bytes }),
    shown + bytes <= level.limit && before + bytes <= usize::MAX ==> out == Ok((before + bytes) as usize),
    out matches Ok(after) ==> after == before + bytes,
))]
fn grow_lease<C, T, E, L>(
    level: &Level<C, T, E, L>, shown: usize, before: usize, bytes: usize,
) -> Result<usize, Denied<'_, C, T, E, L>> {
    if let Err(denied) = raise_target(level, shown, bytes) { return Err(denied); }
    match before.checked_add(bytes) {
        Some(after) => Ok(after),
        None => Err(Denied::TooLarge { level, bytes }),
    }
}

/// A valid return splits the original balance exactly.
/// An inconsistent reading has no remainder and cannot wrap to a large charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        released <= balance ==> out + released == balance,
        released > balance ==> out == 0,
))]
fn remaining(balance: usize, released: usize) -> usize {
    if released > balance { return 0; }
    balance - released
}

/// Takes `bytes` of a budget that was paid for before. A settled lease takes them from the payer first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(books).consistent() ==> stands(*level, old(books).sheet()), level.up is Prepaid, above(*level) == Some(*payer),
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int]
                == old(books).sheet().held[level.depth as int] + if out is Ok { bytes as int } else { 0 }
            &&& final(books).sheet().beside[level.depth as int] == old(books).sheet().beside[level.depth as int]
                || out is Ok && final(books).sheet().beside[level.depth as int] == old(books).sheet().beside[level.depth as int] + bytes
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& stands(*level, final(books).sheet())
        },
    decreases *level, 1nat,
))]
fn take_prepaid<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, payer: &'a Level<C, T, E, L>, lease: &'a L, books: &mut Journal<B>, bytes: usize,
) -> Result<(), Denied<'a, C, T, E, L>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(stands); }
    let (opened, before) = books.lease_of(level, lease, false);
    let Opened::Settled(mut paid) = opened else {
        let observed = books.io.shown(level);
        let out = count(level, books, observed, bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            if books.consistent() {
                if out is Ok {
                    let last = books.sheet();
                    same_above(*payer, start, last);
                    at_rest_covers(*level, last);
                    one_step(*level, start, last, first, own);
                }
            }
        }
        return out;
    };
    let shown = books.io.shown(level);
    let after = match grow_lease(level, shown, before, bytes) {
        Ok(after) => after,
        Err(denied) => return Err(denied),
    };
    let above = take_at(payer, books, bytes);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost asked = books.sheet(); let ghost second = books.seen(); }
    #[cfg(verus_keep_ghost)]
    proof! { if books.consistent() { seen_from_below(*level, *payer, start, first, second, start.held[payer.depth as int]); } }
    match above { Ok(()) => {} Err(refusal) => return Err(refusal) }
    books.set_lease(level, &mut paid, after);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost leased = books.sheet(); let ghost third = books.seen(); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if books.consistent() {
            same_above(*payer, asked, leased);
            at_rest_covers(*level, leased);
            one_step(*level, asked, leased, second, own);
            then_watched(*level, start, asked, first, second, third, own);
        }
    }
    let observed = books.io.shown(level);
    match count(level, books, observed, bytes) {
        Ok(()) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    let last = books.sheet();
                    same_above(*payer, leased, last);
                    at_rest_covers(*level, last);
                    one_step(*level, leased, last, third, own);
                    then_watched(*level, start, leased, first, third, books.seen(), own);
                }
            }
            Ok(())
        }
        Err(refusal) => {
            shrink(level, payer, books, &mut paid, after, before);
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { then_watched(*level, start, leased, first, third, books.seen(), own); } }
            Err(refusal)
        }
    }
}

/// Lowers the lease of `level` to `bytes`, and then gives the rest back to the payer.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(books).consistent() ==> stands(*level, old(books).sheet()), level.up is Prepaid, above(*level) == Some(*payer),
        old(books).consistent() ==> paid_bytes == old(books).sheet().beside[level.depth as int], bytes <= paid_bytes,
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int]
            &&& final(books).sheet().beside[level.depth as int] == bytes
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& stands(*level, final(books).sheet())
        },
    decreases *level, 0nat,
))]
fn shrink<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, payer: &'a Level<C, T, E, L>, books: &mut Journal<B>,
    paid: &mut B::Lease, paid_bytes: usize, bytes: usize,
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(stands); reveal(covered); }
    let rest = remaining(paid_bytes, bytes);
    books.set_lease(level, paid, bytes);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost leased = books.sheet(); let ghost second = books.seen(); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if books.consistent() {
            same_above(*payer, start, leased);
            at_rest_covers(*payer, leased);
            one_step(*level, start, leased, first, own);
        }
    }
    give_at(payer, books, rest);
    #[cfg(verus_keep_ghost)]
    proof! {
        if books.consistent() {
            seen_from_below(*level, *payer, leased, second, books.seen(), leased.held[payer.depth as int] - rest);
            then_watched(*level, start, leased, first, second, books.seen(), own);
        }
    }
}

/// Takes `bytes` of `level` and of every budget above it, or of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(books).consistent() ==> stands(*level, old(books).sheet()),
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& above(*level) is None ==> match out {
                Ok(()) => stepped(*old(books), *final(books), holds_more(old(books).sheet(), level.depth as int, bytes as int)),
                Err(why) => unmoved(*old(books), *final(books)) && no_room(*level, bytes, why),
            }
            &&& counters(*level) > 0 ==> match out {
                Ok(()) => final(books).seen().len() == old(books).seen().len() + counters(*level),
                Err(why) => rolled_back(*level, bytes, why, final(books).seen().len() - old(books).seen().len()),
            }
            &&& level.up is Prepaid ==> (
                final(books).sheet().beside[level.depth as int] == old(books).sheet().beside[level.depth as int]
                || out is Ok && final(books).sheet().beside[level.depth as int]
                    == old(books).sheet().beside[level.depth as int] + bytes
            )
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int]
                == old(books).sheet().held[level.depth as int] + if out is Ok { bytes as int } else { 0 }
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& stands(*level, final(books).sheet())
        },
    decreases *level, 2nat,
))]
pub(super) fn take_at<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut Journal<B>, bytes: usize,
) -> Result<(), Denied<'a, C, T, E, L>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(stands); reveal(counters); reveal(rolled_back); }
    match &level.up {
        Up::Prepaid(payer, lease) => return take_prepaid(level, &**payer, lease, books, bytes),
        // Its own limit answers first, so that an erase that is too large never asks for the turn.
        Up::Beyond(_, _) => {
            let shown = books.io.shown(level);
            if let Err(denied) = raise_target(level, shown, bytes) { return Err(denied); }
        }
        _ => {}
    }
    match take_above(level, books, bytes) { Ok(()) => {} Err(refusal) => return Err(refusal) }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost given = books.sheet(); let ghost second = books.seen(); }
    let observed = books.io.shown(level);
    match count(level, books, observed, bytes) {
        Ok(()) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                if books.consistent() {
                    let last = books.sheet();
                    if let Some(parent) = above(*level) { same_above(parent, given, last); }
                    assert(stands(*level, last));
                    at_rest_covers(*level, last);
                    one_step(*level, given, last, second, own);
                    then_watched(*level, start, given, first, second, books.seen(), own);
                }
            }
            Ok(())
        }
        Err(refusal) => {
            give_above(level, books, bytes);
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { then_watched(*level, start, given, first, second, books.seen(), own); } }
            Err(refusal)
        }
    }
}

/// Gives back `bytes` that the holder of `level` took, to `level` and to every budget above it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(books).consistent() ==> stands(*level, old(books).sheet()),
        old(books).consistent() ==> bytes <= old(books).sheet().held[level.depth as int],
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& above(*level) is None ==> stepped(*old(books), *final(books),
                holds_more(old(books).sheet(), level.depth as int, -(bytes as int)))
            &&& level.up is Prepaid ==> {
                let paid = old(books).sheet().beside[level.depth as int];
                let left = final(books).sheet().beside[level.depth as int];
                left == paid || final(books).sheet().held[level.depth as int] <= left < paid
            }
            &&& counters(*level) > 0 ==> final(books).seen().len() == old(books).seen().len() + counters(*level)
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int] - bytes
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(),
                old(books).sheet().held[level.depth as int] - bytes)
            &&& stands(*level, final(books).sheet())
        },
    decreases *level, 2nat,
))]
pub(super) fn give_at<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: &mut Journal<B>, bytes: usize,
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = books.sheet(); let ghost first = books.seen(); let ghost own = start.held[level.depth as int]; }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(stands); reveal(counters); }
    if let Up::Prepaid(payer, lease) = &level.up {
        let payer = &**payer;
        let (opened, paid_bytes) = books.lease_of(level, lease, false);
        let before = books.lower(level, bytes);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost lowered = books.sheet(); let ghost second = books.seen(); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if books.consistent() {
                same_above(*payer, start, lowered);
                at_rest_covers(*level, lowered);
                one_step(*level, start, lowered, first, own - bytes);
            }
        }
        let left = remaining(before, bytes);
        let Opened::Settled(mut paid) = opened else { return; };
        if left < paid_bytes {
            shrink(level, payer, books, &mut paid, paid_bytes, left);
            #[cfg(verus_keep_ghost)]
            proof! { if books.consistent() { then_watched(*level, start, lowered, first, second, books.seen(), own - bytes); } }
        }
        return;
    }
    let _ = books.lower(level, bytes);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost lowered = books.sheet(); let ghost second = books.seen(); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if books.consistent() {
            if let Some(parent) = above(*level) { same_above(parent, start, lowered); }
            assert(ahead(*level, lowered, bytes as int));
            ahead_covers(*level, lowered, bytes as int);
            one_step(*level, start, lowered, first, own - bytes);
        }
    }
    give_above(level, books, bytes);
    #[cfg(verus_keep_ghost)]
    proof! { if books.consistent() { then_watched(*level, start, lowered, first, second, books.seen(), own - bytes); } }
}

/// Settles the lease of `level`: what it paid for and `level` does not hold goes back to the payer.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(books).consistent() ==> stands(*level, old(books).sheet()),
    ensures
        final(books).consistent() ==> old(books).consistent(),
        final(books).consistent() ==> {
            &&& only_above(level.depth as int, old(books).sheet(), final(books).sheet())
            &&& final(books).sheet().held[level.depth as int] == old(books).sheet().held[level.depth as int]
            &&& watched(*level, old(books).sheet(), old(books).seen(), final(books).seen(), old(books).sheet().held[level.depth as int])
            &&& stands(*level, final(books).sheet())
        },
))]
pub(super) fn settle_at<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(level: &'a Level<C, T, E, L>, books: &mut Journal<B>) {
    if let Up::Prepaid(payer, lease) = &level.up {
        let (opened, paid_bytes) = books.lease_of(level, lease, true);
        let Opened::Settled(mut paid) = opened else { return; };
        let shown = books.io.shown(level);
        if shown < paid_bytes { shrink(level, &**payer, books, &mut paid, paid_bytes, shown); }
    }
}

/// The account of one reservation: its budget, and every budget above it.
pub struct Chain<'a, C, T, E, L, B> {
    pub level: &'a Level<C, T, E, L>,
    pub books: Journal<B>,
    #[cfg(verus_keep_ghost)]
    pub others: Ghost<int>,
}

/// The account of a reservation that holds `bytes` of `level`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stands(*level, books.sheet()), bytes <= books.sheet().held[level.depth as int],
    ensures
        out.consistent() == books.consistent(), out.stands(), out.taken() == bytes, *out.level == *level,
        out.books == books,
        out.most() - out.taken() == level.limit - books.sheet().held[level.depth as int],
))]
pub(super) fn account<'a, C, T, E, L, B: CounterIo<'a, C, T, E, L>>(
    level: &'a Level<C, T, E, L>, books: Journal<B>, bytes: usize,
) -> Chain<'a, C, T, E, L, B> {
    #[cfg(verus_keep_ghost)]
    let others: Ghost<int> = verus_exec_expr!(Ghost(books.sheet().held[level.depth as int] - bytes));
    let _ = bytes;
    Chain {
        level,
        books,
        #[cfg(verus_keep_ghost)]
        others,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Who holds what of a budget itself says nothing of the budgets above it.
pub proof fn others_below_do_not_matter<C, T, E, L>(level: Level<C, T, E, L>, before: Sheet, after: Sheet)
    requires
        stands(level, before), after.held == before.held, after.beside == before.beside,
        forall|at: int| at < level.depth ==> #[trigger] after.others[at] == before.others[at],
    ensures stands(level, after),
    decreases level.depth,
{
    reveal(stands);
    if let Some(parent) = above(level) { others_below_do_not_matter(parent, before, after); }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, C, T, E, L, B> Account<Denied<'a, C, T, E, L>> for Chain<'a, C, T, E, L, B>
where
    B: CounterIo<'a, C, T, E, L>,
{
    fn take(&mut self, bytes: usize) -> Result<(), Denied<'a, C, T, E, L>> {
        let out = take_at(self.level, &mut self.books, bytes);
        #[cfg(verus_keep_ghost)]
        proof! { reveal(stands); }
        out
    }
    fn give_back(&mut self, bytes: usize) { give_at::<C, T, E, L, B>(self.level, &mut self.books, bytes); }
    fn refuse(&mut self, bytes: usize) -> Denied<'a, C, T, E, L> { Denied::TooLarge { level: self.level, bytes } }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_release_during_overdraft_admission_moves_part_of_the_rollback_to_the_parent() {
    use super::{journal, MemoryBudget};

    let cases: &[(&[usize], &[usize], &[usize])] = &[
        (&[4], &[5], &[5]),
        (&[1, 0, 2, 1], &[5], &[5]),
        (&[1, 0, 2, 1], &[5, 6], &[6, 5]),
        (&[1, 0, 2, 1], &[5, 6], &[5, 6]),
        (&[4], &[6, 5], &[5, 6]),
        (&[4], &[6, 5], &[6, 5]),
    ];
    for &(drops, claims, cancellations) in cases {
        let node = MemoryBudget::new(8);
        let child = node.overdraft_within(10, Default::default());
        let mut books = journal();
        for &pending in claims {
            assert!(admitted(books.io.shown(&child), pending, child.limit).is_some());
        }

        let releasing: Vec<_> = drops.iter().map(|&bytes| child.reserve(bytes).unwrap()).collect();
        let second = child.reserve(4).unwrap();
        let third = child.reserve(2).unwrap();
        for &pending in claims {
            assert!(take_above(&child, &mut books, pending).is_ok());
        }
        let mut left = 10;
        for lease in releasing {
            left -= lease.bytes();
            drop(lease);
            assert_eq!((node.used_bytes(), child.used_bytes()), (8, left));
            assert!(node.overdraft().try_reserve(9).is_none());
        }
        for &pending in cancellations {
            assert_eq!((node.used_bytes(), child.used_bytes()), (8, 6));
            assert!(node.overdraft().try_reserve(9).is_none());
            let observed = books.io.shown(&child);
            assert!(matches!(count(&child, &mut books, observed, pending),
                Err(Denied::Full { shown: 6, bytes, .. }) if bytes == pending));
            give_above(&child, &mut books, pending);
        }
        assert_eq!((node.used_bytes(), child.used_bytes()), (6, 6));
        assert!(node.overdraft().try_reserve(9).is_some());
        drop((second, third));
        assert_eq!((node.used_bytes(), child.used_bytes()), (0, 0));
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_release_cannot_wrap_an_inconsistent_reading() {
    assert_eq!(remaining(0, usize::MAX), 0);
    assert_eq!(remaining(usize::MAX, usize::MAX), 0);
    assert_eq!(remaining(usize::MAX, 1), usize::MAX - 1);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_local_limit_refuses_before_lease_overflow() {
    let budget = level::<(), (), (), ()>(Up::Root, 10, ());
    assert!(matches!(grow_lease(&budget, 9, usize::MAX, 2),
        Err(Denied::Full { bytes: 2, shown: 9, .. })));
    assert!(matches!(grow_lease(&budget, 8, usize::MAX, 2),
        Err(Denied::TooLarge { bytes: 2, .. })));
    assert!(matches!(grow_lease(&budget, 8, 6, 2), Ok(8)));
}
