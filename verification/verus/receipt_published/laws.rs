//! A purge receipt says that an erase is done in every database. It is published once, from a proposal that knew every root owed.

use super::{
    log_census::{ascending, opened, others, stored, times},
    register::Ruling,
    step::{Publication, Receipt, Standing, debts, giving_up, owed, owing, proposing, publishing, withdrawing},
};
use crate::keyed::{Asked, Contained};
use vstd::prelude::*;

verus! {

/// RECEIPT-PUBLISHED-1: "done" is said once. A receipt that is published is told as it stands, and no step writes over it.
fn a_published_receipt_is_told_as_it_stands<P: Clone, L, E, Check: FnOnce(&P) -> Result<P, E>>(
    held: &Standing<P, L>, later: &P, judged: u64, late: L, checked: Check,
)
    requires held.receipt is PublishedDelta, forall|receipt: &P| #[trigger] call_requires(checked, (receipt,)),
{
    let told = publishing(held, checked);
    assert(told matches Ok(Publication::Stands(receipt)) && held.receipt == Receipt::PublishedDelta(*receipt));
    let propose = proposing(Some(held), later, judged);
    let withdraw = withdrawing(Some(&held.receipt));
    let owe = owing(Some(held), late);
    let give_up = giving_up(Some(held), judged);
    assert(!(propose is Write) && !(withdraw is Write) && owe is Keep && !(give_up is Write));
}

/// RECEIPT-PUBLISHED-2: what is published was proposed over the count of debts that was read before its evidence, and it passed
/// the whole check. No root was owed between.
fn what_is_published_knew_every_root<P: Clone, L, E, Check: FnOnce(&P) -> Result<P, E>>(
    read: Option<&Standing<P, L>>, at_proposal: Option<&Standing<P, L>>, receipt: &P, checked: Check,
)
    requires forall|receipt: &P| #[trigger] call_requires(checked, (receipt,)),
{
    let judged = owed(read);
    if let Ruling::Write(standing) = proposing(at_proposal, receipt, judged) {
        assert(debts(at_proposal) == debts(read));
        let out = publishing(&standing, checked);
        assert(!(out matches Ok(Publication::Stands(_))) && !(out matches Ok(Publication::Nothing)));
        if let Ok(Publication::Write(next, proposed)) = out {
            assert(cloned::<P>(*receipt, *proposed));
            assert(next.owed == debts(read));
            assert(exists|kept: P| next.receipt == Receipt::<P>::PublishedDelta(kept) && #[trigger] call_ensures(checked, (proposed,), Ok::<P, E>(kept)));
        }
    }
}

/// RECEIPT-PUBLISHED-3: an owed erase is not told as done. A root that is owed before the publisher writes leaves no proposal to publish,
/// and the record is another one than it read, so its own write does not land either.
fn a_root_owed_before_the_write_stops_it<P, L, E, Check: FnOnce(&P) -> Result<P, E>>(held: &Standing<P, L>, late: L, checked: Check)
    requires !(held.receipt is PublishedDelta), forall|receipt: &P| #[trigger] call_requires(checked, (receipt,)),
{
    let owes = owing(Some(held), late);
    assert((owes is Write) <==> held.owed < u64::MAX);
    assert((owes is Refuse) <==> held.owed == u64::MAX);
    if let Ruling::Write(next) = owes {
        assert(next.owed == held.owed + 1);
        let out = publishing(&next, checked);
        assert(out matches Ok(Publication::Nothing));
    }
}

/// RECEIPT-PUBLISHED-4: a proposal that was taken back, and a receipt that was given up, are not published.
fn nothing_is_published_after_it_was_taken_back<P, L, E, Check: FnOnce(&P) -> Result<P, E>>(
    held: Option<&Standing<P, L>>, judged: u64, checked: Check,
)
    requires forall|receipt: &P| #[trigger] call_requires(checked, (receipt,)),
{
    if let Ruling::Write(next) = giving_up(held, judged) {
        let out = publishing(&next, checked);
        assert(out matches Ok(Publication::Nothing));
    }
}

/// `all` holds `x`, and so counts it.
proof fn counted(all: Seq<u128>, x: u128)
    ensures all.contains(x) <==> times(all, x) > 0,
    decreases all.len(),
{
    reveal(times);
    if all.len() > 0 {
        let before = all.drop_last();
        counted(before, x);
        if all.contains(x) && all.last() != x {
            let i = choose|i: int| 0 <= i < all.len() && all[i] == x;
            assert(before[i] == x);
        }
        if before.contains(x) {
            let i = choose|i: int| 0 <= i < before.len() && before[i] == x;
            assert(all[i] == x);
        }
        if all.last() == x { assert(all[all.len() - 1] == x); }
    }
}

proof fn without_the_first(all: Seq<u128>, x: u128)
    requires all.len() > 0,
    ensures times(all, x) == times(others(all), x) + (if all[0] == x { 1nat } else { 0nat }),
    decreases all.len(),
{
    reveal(times);
    if all.len() == 1 {
        assert(all.drop_last().len() == 0);
        assert(times(all.drop_last(), x) == 0);
        assert(others(all).len() == 0);
    } else {
        without_the_first(all.drop_last(), x);
        assert(others(all).drop_last() =~= others(all.drop_last()));
        assert(others(all).last() == all.last());
    }
}

/// Two ascending lists that hold the same are the same.
proof fn one_order(one: Seq<u128>, other: Seq<u128>)
    requires ascending(one), ascending(other), forall|x: u128| #[trigger] times(one, x) == times(other, x),
    ensures one =~= other,
    decreases one.len(),
{
    reveal(times);
    if one.len() == 0 {
        if other.len() > 0 { assert(times(one, other.last()) == times(other, other.last())); }
    } else {
        let (a, b) = (one.last(), if other.len() > 0 { other.last() } else { 0 });
        assert(times(one, a) == times(other, a));
        assert(other.len() > 0);
        assert(times(one, b) == times(other, b));
        counted(other, a);
        counted(one, b);
        let i = choose|i: int| 0 <= i < other.len() && other[i] == a;
        let j = choose|j: int| 0 <= j < one.len() && one[j] == b;
        assert(other[i] <= other[other.len() - 1]);
        assert(one[j] <= one[one.len() - 1]);
        assert(a == b);
        assert forall|x: u128| #[trigger] times(one.drop_last(), x) == times(other.drop_last(), x) by {
            assert(times(one, x) == times(other, x));
        }
        one_order(one.drop_last(), other.drop_last());
        assert(one =~= one.drop_last().push(a));
        assert(other =~= other.drop_last().push(b));
    }
}

/// RECEIPT-PUBLISHED-5: a reader gets the databases that were published, each of them and in their order, though the archive does not store the
/// members of the settlement.
fn a_reader_gets_every_database_back<M: Asked<u128>>(databases: &[u128], members: &[u128], set: &M)
    requires
        databases@.len() > 0, ascending(others(databases@)), ascending(members@), members@.contains(databases@[0]),
        forall|x: u128| #[trigger] set.has(x) == members@.contains(x),
        forall|x: u128| #[trigger] members@.contains(x) ==> times(members@, x) == 1 && times(databases@, x) == 1,
{
    let kept = stored(databases, set);
    let out = opened(databases[0], &kept, members);
    assert(out is Ok);
    if let Ok(all) = out {
        proof {
            assert forall|x: u128| #[trigger] times(others(all@), x) == times(others(databases@), x) by {
                without_the_first(databases@, x);
                counted(members@, x);
                assert(set.has(x) == members@.contains(x));
                assert(times(kept@, x) == (if set.has(x) { 0 } else { times(databases@, x) }));
            }
            one_order(others(all@), others(databases@));
            assert(all@ =~= seq![all@[0]].add(others(all@)));
            assert(databases@ =~= seq![databases@[0]].add(others(databases@)));
            assert(all@ =~= databases@);
        }
    }
}

}
