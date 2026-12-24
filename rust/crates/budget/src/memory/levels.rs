//! What one claim does at one budget: to its own count, to the budgets above it, and to what stands beside them.
//!
//! A claim that is refused leaves every one of them as it was, however far it got. What is given back goes to each of them
//! once, and to an overdraft's parent only what the parent gave. `verification/verus/budget_level` proves it for each kind
//! of budget. The budgets above are one [`Account`] here, so a chain of any length follows from the budget at its top down.
//!
//! What others move at the same time is behind [`Count`] and [`Reserve`]. Their promises are about a shared counter and
//! about a lock, and `MemoryBudget` keeps them by reading.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::held::{Account, Held, admitted};
#[cfg(verus_keep_ghost)]
use super::held::Ledger;

/// A count that other threads move as well.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Count<R>: super::held::Ledger + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.most()))]
    fn limit(&self) -> usize;

    /// What the count shows now. It may be another number at once.
    fn shown(&self) -> usize;

    /// Moves the count from `from` to `to`, or says what it shows where that is not `from`. It shows at least what this handle
    /// has taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires from <= to,
        ensures
            final(self).most() == old(self).most(),
            out is Ok ==> old(self).taken() <= from && final(self).taken() == old(self).taken() + (to - from),
            out is Err ==> final(self).taken() == old(self).taken(),
    ))]
    fn raise(&mut self, from: usize, to: usize) -> Result<(), usize>;

    /// Lowers the count by `bytes`, and gives what it showed before.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).most() == old(self).most(),
        final(self).taken() == old(self).taken() - bytes,
    ))]
    fn lower(&mut self, bytes: usize) -> usize;

    /// The refusal of `bytes` where the count shows `shown`.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).most() == old(self).most(),
        final(self).taken() == old(self).taken(),
    ))]
    fn refused(&mut self, bytes: usize, shown: usize) -> R;
}

/// The bytes that an overdraft holds beyond its parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Reserve<R>: super::held::Ledger + Sized {
    /// Holds `bytes` more beyond the parent, if it is the turn of this overdraft.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).taken() == old(self).taken() + if out { bytes as int } else { 0 },
    ))]
    fn hold(&mut self, bytes: usize) -> bool;

    /// Of `bytes` that go back, those that were held here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= bytes, final(self).taken() == old(self).taken() - out,
    ))]
    fn repay(&mut self, bytes: usize) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).taken() == old(self).taken()))]
    fn refused(&mut self, bytes: usize) -> R;
}

#[cfg(verus_keep_ghost)]
verus! {

/// The account moved by `by` and has the same limit.
pub(super) open spec fn moved<A: Ledger>(before: A, after: A, by: int) -> bool {
    after.taken() == before.taken() + by && after.most() == before.most()
}

/// What a claim moves: all of it, or nothing.
pub(super) open spec fn claimed<R>(out: Result<(), R>, bytes: usize) -> int {
    if out is Ok { bytes as int } else { 0 }
}

impl<C: Ledger> Ledger for Own<C> {
    open spec fn taken(&self) -> int { self.0.taken() }
    open spec fn most(&self) -> int { self.0.most() }
}

impl<A: Ledger, B: Ledger> Ledger for Pair<A, B> {
    open spec fn taken(&self) -> int { self.last.taken() }
    open spec fn most(&self) -> int { self.last.most() }
}

}

/// Takes `bytes` where the count has room for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved(*old(count), *final(count), claimed(out, bytes)),
    out is Ok ==> final(count).taken() <= final(count).most(),
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
fn take_own<R, C: Count<R>>(count: &mut C, bytes: usize) -> Result<(), R> {
    let mut current = count.shown();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant count.taken() == old(count).taken(), count.most() == old(count).most(),
    ))]
    loop {
        let next = match admitted(current, bytes, count.limit()) {
            Some(next) => next,
            None => return Err(count.refused(bytes, current)),
        };
        match count.raise(current, next) {
            Ok(()) => return Ok(()),
            Err(shown) => current = shown,
        }
    };
}

/// The count of one budget as an account.
pub struct Own<C>(pub C);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, C: Count<R>> Account<R> for Own<C> {
    fn take(&mut self, bytes: usize) -> Result<(), R> { take_own(&mut self.0, bytes) }
    fn give_back(&mut self, bytes: usize) { let _ = self.0.lower(bytes); }
    fn refuse(&mut self, bytes: usize) -> R {
        let shown = self.0.shown();
        self.0.refused(bytes, shown)
    }
}

/// Two accounts that take and give back the same bytes: `first` stands above `last`.
pub struct Pair<A, B> {
    pub first: A,
    pub last: B,
}

/// Takes `bytes` from both, the first one first, or from none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved(*old(first), *final(first), claimed(out, bytes)),
    moved(*old(last), *final(last), claimed(out, bytes)),
    out is Ok ==> final(first).taken() <= final(first).most() && final(last).taken() <= final(last).most(),
))]
pub(super) fn take_both<R, A: Account<R>, B: Account<R>>(first: &mut A, last: &mut B, bytes: usize) -> Result<(), R> {
    match first.take(bytes) {
        Ok(()) => {}
        Err(refusal) => return Err(refusal),
    }
    match last.take(bytes) {
        Ok(()) => Ok(()),
        Err(refusal) => {
            first.give_back(bytes);
            Err(refusal)
        }
    }
}

/// Gives `bytes` back to both, once each.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    moved(*old(first), *final(first), -(bytes as int)),
    moved(*old(last), *final(last), -(bytes as int)),
))]
pub(super) fn give_both<R, A: Account<R>, B: Account<R>>(first: &mut A, last: &mut B, bytes: usize) {
    last.give_back(bytes);
    first.give_back(bytes);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, A: Account<R>, B: Account<R>> Account<R> for Pair<A, B> {
    fn take(&mut self, bytes: usize) -> Result<(), R> { take_both(&mut self.first, &mut self.last, bytes) }
    fn give_back(&mut self, bytes: usize) { give_both::<R, A, B>(&mut self.first, &mut self.last, bytes); }
    fn refuse(&mut self, bytes: usize) -> R { self.last.refuse(bytes) }
}

/// Takes `bytes` for an overdraft: from its own limit, and then from the parent, or beyond it where the parent has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved(*old(own), *final(own), claimed(out, bytes)),
    out is Ok ==> final(own).taken() <= final(own).most(),
    final(above).most() == old(above).most(),
    final(above).taken() + final(beyond).taken() == old(above).taken() + old(beyond).taken() + claimed(out, bytes),
    out is Err ==> final(above).taken() == old(above).taken(),
    final(beyond).taken() == old(beyond).taken() || final(above).taken() == old(above).taken(),
))]
pub(super) fn take_beyond<R, O: Account<R>, A: Account<R>, E: Reserve<R>>(
    own: &mut O, above: &mut A, beyond: &mut E, bytes: usize,
) -> Result<(), R> {
    match own.take(bytes) {
        Ok(()) => {}
        Err(refusal) => return Err(refusal),
    }
    if bytes == 0 { return Ok(()); }
    match above.take(bytes) {
        Ok(()) => Ok(()),
        Err(_) => {
            if beyond.hold(bytes) { return Ok(()); }
            own.give_back(bytes);
            Err(beyond.refused(bytes))
        }
    }
}

/// Gives back `bytes` of an overdraft. What it held beyond its parent ends first, and the parent gets the rest.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    moved(*old(own), *final(own), -(bytes as int)),
    final(above).most() == old(above).most(),
    final(above).taken() + final(beyond).taken() == old(above).taken() + old(beyond).taken() - bytes,
    final(above).taken() <= old(above).taken(), final(beyond).taken() <= old(beyond).taken(),
))]
pub(super) fn give_beyond<R, O: Account<R>, A: Account<R>, E: Reserve<R>>(
    own: &mut O, above: &mut A, beyond: &mut E, bytes: usize,
) {
    own.give_back(bytes);
    let repaid = beyond.repay(bytes);
    above.give_back(bytes - repaid);
}

/// Takes `bytes` for a budget that was paid for before. Until it is `settled` its `lease` covers its whole limit. After that
/// the lease grows with what the budget holds, and is paid `above`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved(*old(own), *final(own), claimed(out, bytes)),
    out is Ok ==> final(own).taken() <= final(own).most(),
    final(lease).spec_bytes() == old(lease).spec_bytes() + if settled { claimed(out, bytes) } else { 0 },
    moved(*old(above), *final(above), final(lease).spec_bytes() - old(lease).spec_bytes()),
))]
pub(super) fn take_prepaid<R, C: Count<R>, A: Account<R>>(
    own: &mut C, settled: bool, lease: &mut Held, above: &mut A, bytes: usize,
) -> Result<(), R> {
    if !settled { return take_own(own, bytes); }
    let shown = own.shown();
    match admitted(shown, bytes, own.limit()) {
        Some(_) => {}
        None => return Err(own.refused(bytes, shown)),
    }
    let before = lease.bytes();
    match lease.extend(bytes, above) {
        Ok(()) => {}
        Err(refusal) => return Err(refusal),
    }
    match take_own(own, bytes) {
        Ok(()) => Ok(()),
        Err(refusal) => {
            lease.keep(before, above);
            Err(refusal)
        }
    }
}

/// Gives back `bytes` of a budget that was paid for before, and says what its count still shows. Once it is `settled` its
/// lease covers no more than that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved(*old(own), *final(own), -(bytes as int)),
    final(lease).spec_bytes() == if settled && out < old(lease).spec_bytes() { out } else { old(lease).spec_bytes() },
    moved(*old(above), *final(above), final(lease).spec_bytes() - old(lease).spec_bytes()),
))]
pub(super) fn give_prepaid<R, C: Count<R>, A: Account<R>>(
    own: &mut C, settled: bool, lease: &mut Held, above: &mut A, bytes: usize,
) -> usize {
    let before = own.lower(bytes);
    let left = if bytes <= before { before - bytes } else { 0 };
    if settled { lease.keep(left, above); }
    left
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A count that nobody else moves. It says once that it moved, as a count does that another thread moved.
    struct Alone { used: usize, limit: usize, missed: bool }
    impl Count<&'static str> for Alone {
        fn limit(&self) -> usize { self.limit }
        fn shown(&self) -> usize { self.used }
        fn raise(&mut self, from: usize, to: usize) -> Result<(), usize> {
            if std::mem::replace(&mut self.missed, false) || from != self.used { return Err(self.used); }
            self.used = to;
            Ok(())
        }
        fn lower(&mut self, bytes: usize) -> usize {
            self.used -= bytes;
            self.used + bytes
        }
        fn refused(&mut self, _: usize, _: usize) -> &'static str { "full" }
    }
    struct Turn { held: usize, mine: bool }
    impl Reserve<&'static str> for Turn {
        fn hold(&mut self, bytes: usize) -> bool {
            if self.mine { self.held += bytes; }
            self.mine
        }
        fn repay(&mut self, bytes: usize) -> usize {
            let repaid = bytes.min(self.held);
            self.held -= repaid;
            repaid
        }
        fn refused(&mut self, _: usize) -> &'static str { "lent" }
    }
    fn alone(used: usize, limit: usize) -> Alone { Alone { used, limit, missed: true } }

    #[test]
    fn a_refusal_at_any_level_leaves_every_level_as_it_was() {
        for (fair, above, own, taken) in [(9, 9, 9, true), (4, 9, 9, false), (9, 4, 9, false), (9, 9, 4, false)] {
            let below = Pair { first: Own(alone(1, above)), last: Own(alone(2, own)) };
            let mut level = Pair { first: Own(alone(3, fair)), last: below };
            assert_eq!(level.take(5).is_ok(), taken);
            let more = if taken { 5 } else { 0 };
            assert_eq!((level.first.0.used, level.last.first.0.used, level.last.last.0.used), (3 + more, 1 + more, 2 + more));
            level.give_back(more);
            assert_eq!((level.first.0.used, level.last.first.0.used, level.last.last.0.used), (3, 1, 2));
        }
    }

    #[test]
    fn an_overdraft_gives_its_parent_only_what_the_parent_gave() {
        let (mut own, mut above, mut beyond) = (Own(alone(0, 100)), Own(alone(0, 10)), Turn { held: 0, mine: false });
        assert_eq!(take_beyond(&mut own, &mut above, &mut beyond, 8), Ok(()));
        assert_eq!(take_beyond(&mut own, &mut above, &mut beyond, 5), Err("lent"));
        assert_eq!((own.0.used, above.0.used, beyond.held), (8, 8, 0));
        beyond.mine = true;
        assert_eq!(take_beyond(&mut own, &mut above, &mut beyond, 5), Ok(()));
        assert_eq!((own.0.used, above.0.used, beyond.held), (13, 8, 5));
        assert_eq!(take_beyond(&mut own, &mut above, &mut beyond, 88), Err("full"));
        give_beyond(&mut own, &mut above, &mut beyond, 8);
        assert_eq!((own.0.used, above.0.used, beyond.held), (5, 5, 0));
        give_beyond(&mut own, &mut above, &mut beyond, 5);
        assert_eq!((own.0.used, above.0.used, beyond.held), (0, 0, 0));
    }

    #[test]
    fn a_settled_budget_pays_for_what_it_holds() {
        let (mut own, mut above, mut lease) = (alone(0, 10), Own(alone(0, 12)), Held::nothing());
        assert!(lease.extend(10, &mut above).is_ok());
        assert_eq!(take_prepaid(&mut own, false, &mut lease, &mut above, 4), Ok(()));
        assert_eq!((own.used, lease.bytes(), above.0.used), (4, 10, 10));
        lease.keep(4, &mut above);
        assert_eq!(take_prepaid(&mut own, true, &mut lease, &mut above, 7), Err("full"));
        assert_eq!(take_prepaid(&mut own, true, &mut lease, &mut above, 3), Ok(()));
        assert_eq!((own.used, lease.bytes(), above.0.used), (7, 7, 7));
        above.0.limit = 8;
        assert_eq!(take_prepaid(&mut own, true, &mut lease, &mut above, 2), Err("full"), "the budget above has no room");
        assert_eq!(give_prepaid(&mut own, true, &mut lease, &mut above, 7), 0);
        assert_eq!((own.used, lease.bytes(), above.0.used), (0, 0, 0));
    }
}
