//! The databases whose logs a receipt answers for. A receipt names its issuer first, then all the others in ascending order.
//! The archive stores only those that are no members of its settlement, and a reader puts the members back.
//!
//! A database is a number here, in the order of its bytes. Verus area `receipt_published`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::keyed::Asked;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::keyed::Contained;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the stored databases do not open.
pub(super) enum Unopened {
    Unordered,
    /// The settlement has no line for the issuer.
    NoIssuer,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn ascending(all: Seq<u128>) -> bool { forall|a: int, b: int| 0 <= a <= b < all.len() ==> #[trigger] all[a] <= #[trigger] all[b] }

/// How often `x` stands in `all`.
#[verifier::opaque]
pub(crate) open spec fn times(all: Seq<u128>, x: u128) -> nat
    decreases all.len(),
{
    if all.len() == 0 { 0 } else { times(all.drop_last(), x) + (if all.last() == x { 1nat } else { 0nat }) }
}

/// What stands behind the issuer.
pub(crate) open spec fn others(all: Seq<u128>) -> Seq<u128> { all.subrange(1, all.len() as int) }

proof fn one_more(all: Seq<u128>, at: int)
    requires 0 <= at < all.len(),
    ensures forall|x: u128| #[trigger] times(all.take(at + 1), x) == times(all.take(at), x) + (if all[at] == x { 1nat } else { 0nat }),
{
    reveal(times);
    let next = all.take(at + 1);
    assert(next.drop_last() =~= all.take(at));
    assert(next.last() == all[at]);
}

proof fn pushed(all: Seq<u128>, item: u128)
    ensures forall|x: u128| #[trigger] times(all.push(item), x) == times(all, x) + (if item == x { 1nat } else { 0nat }),
{
    reveal(times);
    assert(all.push(item).drop_last() =~= all);
    assert(all.push(item).last() == item);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ascending(all@)))]
fn is_ascending(all: &[u128]) -> bool {
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at,
            at <= all@.len() || (at == 1 && all@.len() == 0),
            forall|a: int, b: int| 0 <= a <= b < at && b < all@.len() ==> #[trigger] all@[a] <= #[trigger] all@[b],
        decreases all@.len() + 1 - at,
    ))]
    while at < all.len() {
        if all[at - 1] > all[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all@[at - 1] > all@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == all@.contains(item)))]
fn names(all: &[u128], item: u128) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= all@.len(), forall|i: int| 0 <= i < at ==> #[trigger] all@[i] != item,
        decreases all@.len() - at,
    ))]
    while at < all.len() {
        if all[at] == item {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all@[at as int] == item); }
            return true;
        }
        at += 1;
    }
    false
}

/// The databases that the archive stores: `databases` without the `members`, each as often as it stands there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|x: u128| #[trigger] times(out@, x) == (if members.has(x) { 0 } else { times(databases@, x) }),
    databases@.len() > 0 && members.has(databases@[0]) && ascending(others(databases@)) ==> ascending(out@),
))]
pub(super) fn stored<M: Asked<u128>>(databases: &[u128], members: &M) -> Vec<u128> {
    let mut out: Vec<u128> = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|x: u128| #[trigger] times(out@, x) == 0 by { reveal(times); }
        assert forall|x: u128| #[trigger] times(databases@.take(0), x) == 0 by { reveal(times); }
        assert forall|a: int, b: int| ascending(others(databases@)) && 1 <= a <= b < databases@.len()
            implies #[trigger] databases@[a] <= #[trigger] databases@[b] by {
            assert(others(databases@)[a - 1] == databases@[a] && others(databases@)[b - 1] == databases@[b]);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= databases@.len(),
            forall|x: u128| #[trigger] times(out@, x) == (if members.has(x) { 0 } else { times(databases@.take(at as int), x) }),
            ascending(others(databases@)) ==> forall|a: int, b: int| 1 <= a <= b < databases@.len() ==> #[trigger] databases@[a] <= #[trigger] databases@[b],
            databases@.len() > 0 && members.has(databases@[0]) && ascending(others(databases@)) ==> {
                &&& ascending(out@)
                &&& at == 0 ==> out@.len() == 0
                &&& forall|p: int, q: int| 0 <= p < out@.len() && 1 <= q && at <= q < databases@.len() ==> #[trigger] out@[p] <= #[trigger] databases@[q]
            },
        decreases databases@.len() - at,
    ))]
    while at < databases.len() {
        let database = databases[at];
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more(databases@, at as int);
            pushed(out@, database);
        }
        if !members.holds(&database) { out.push(database); }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(databases@.take(databases@.len() as int) =~= databases@); }
    out
}

/// All databases of the receipt: `issuer`, then `extras` and the other `members` in one ascending order. A database that stands
/// in both comes twice, so the check of the receipt refuses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(all) => {
        &&& ascending(extras@) && members@.contains(issuer)
        &&& all@.len() > 0 && all@[0] == issuer
        &&& forall|x: u128| #[trigger] times(others(all@), x) == times(extras@, x) + (if x == issuer { 0 } else { times(members@, x) })
        &&& ascending(members@) ==> ascending(others(all@))
    },
    Err(Unopened::Unordered) => !ascending(extras@),
    Err(Unopened::NoIssuer) => !members@.contains(issuer),
}))]
pub(super) fn opened(issuer: u128, extras: &[u128], members: &[u128]) -> Result<Vec<u128>, Unopened> {
    if !is_ascending(extras) { return Err(Unopened::Unordered); }
    if !names(members, issuer) { return Err(Unopened::NoIssuer); }
    let mut all: Vec<u128> = Vec::new();
    all.push(issuer);
    let mut extra: usize = 0;
    let mut member: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(others(all@) =~= Seq::<u128>::empty());
        assert forall|x: u128| #[trigger] times(others(all@), x) == 0 by { reveal(times); }
        assert(extras@.take(0) =~= others(all@));
        assert(members@.take(0) =~= others(all@));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            extra <= extras@.len(), member <= members@.len(),
            ascending(extras@), members@.contains(issuer),
            all@.len() > 0, all@[0] == issuer,
            forall|x: u128| #[trigger] times(others(all@), x)
                == times(extras@.take(extra as int), x) + (if x == issuer { 0 } else { times(members@.take(member as int), x) }),
            ascending(members@) ==> {
                &&& ascending(others(all@))
                &&& forall|p: int, q: int| 0 <= p < others(all@).len() && extra <= q < extras@.len() ==> #[trigger] others(all@)[p] <= #[trigger] extras@[q]
                &&& forall|p: int, q: int| 0 <= p < others(all@).len() && member <= q < members@.len() ==> #[trigger] others(all@)[p] <= #[trigger] members@[q]
            },
        decreases (extras@.len() - extra) + (members@.len() - member),
    ))]
    while extra < extras.len() || member < members.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = others(all@); }
        if member == members.len() || (extra < extras.len() && extras[extra] <= members[member]) {
            let next = extras[extra];
            #[cfg(verus_keep_ghost)]
            proof! {
                one_more(extras@, extra as int);
                pushed(before, next);
                assert(others(all@.push(next)) =~= before.push(next));
            }
            all.push(next);
            extra += 1;
        } else {
            let next = members[member];
            #[cfg(verus_keep_ghost)]
            proof! {
                one_more(members@, member as int);
                pushed(before, next);
                assert(others(all@.push(next)) =~= before.push(next));
            }
            if next != issuer { all.push(next); }
            member += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(extras@.take(extras@.len() as int) =~= extras@);
        assert(members@.take(members@.len() as int) =~= members@);
    }
    Ok(all)
}
