//! What each submitted operation changes in each bound group, and every group's ordered history of those changes.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use super::prefix::{Crossing, Prefix};
use crate::submit::BoundDisposition;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::prefix::{Step, balance, balance_prefix, bounded, crosses, first_at};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

/// Where one row counts: its group, and what it adds to the group's bounded quantity.
#[derive(Clone, Copy)]
pub(super) struct Share {
    pub(super) group: usize,
    pub(super) quantity: i128,
}

/// One operation's nonzero net change of a group, under the maximum in force for the operation.
pub(super) struct Debit {
    pub(super) group: usize,
    pub(super) max: u64,
    pub(super) delta: i128,
}

/// Why an operation's change has no disposition.
pub(super) enum Unruled {
    /// The change names no disposition, or owes debt on a group the fit condition tests.
    Invalid,
    /// Only a writer of the bound may add exposure without a declared debit.
    Unauthorized,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// One write's effect on one total: the share of the row it replaces and of the row it leaves.
    pub(super) struct Edit { pub max: u64, pub before: Option<Share>, pub after: Option<Share> }

    /// A submitted operation as the bounds see it.
    pub(super) struct Op<S> {
        pub edits: Seq<Edit>,
        /// A client mutation of a table, which declares each of its debits.
        pub client: bool,
        pub supplied: spec_fn(int) -> Option<BoundDisposition>,
        pub at: S,
    }

    pub(super) open spec fn amount(share: Option<Share>, group: int) -> int {
        match share { Some(share) => if share.group == group { share.quantity as int } else { 0 }, None => 0 }
    }

    /// The net change `edits` make to the group's bounded quantity.
    pub(super) open spec fn net(edits: Seq<Edit>, group: int) -> int
        decreases edits.len()
    {
        if edits.len() == 0 { 0 } else {
            net(edits.drop_last(), group) + amount(edits.last().after, group) - amount(edits.last().before, group)
        }
    }

    pub(super) open spec fn names(share: Option<Share>, group: int) -> bool { share matches Some(share) && share.group == group }

    /// The maximum the group is judged under: its declaration's when the operation first reaches it.
    pub(super) open spec fn limit(edits: Seq<Edit>, group: int) -> Option<u64>
        decreases edits.len()
    {
        if edits.len() == 0 { None } else {
            let last = edits.last();
            match limit(edits.drop_last(), group) {
                Some(max) => Some(max),
                None => if names(last.before, group) || names(last.after, group) { Some(last.max) } else { None },
            }
        }
    }

    /// Every edit of a group is under one maximum: the operation wrote under a single declaration.
    pub(super) open spec fn declared(edits: Seq<Edit>) -> bool {
        forall|i: int, group: int| 0 <= i < edits.len() && (names(#[trigger] edits[i].before, group) || names(edits[i].after, group))
            ==> #[trigger] limit(edits, group) == Some(edits[i].max)
    }

    impl<S> Op<S> {
        /// A growing group refuses past its maximum exactly when its client declared that.
        pub(super) open spec fn refuses(self, group: int) -> bool {
            net(self.edits, group) > 0 && self.client && (self.supplied)(group) == Some(BoundDisposition::Refuse)
        }

        pub(super) open spec fn step(self, group: int) -> Step<S> {
            Step {
                max: limit(self.edits, group)->0, delta: net(self.edits, group) as i128, refuses: self.refuses(group), at: self.at,
            }
        }
    }

    /// The group's steps: one for each operation that changes it, in submitted order.
    pub(super) open spec fn history<S>(ops: Seq<Op<S>>, group: int) -> Seq<Step<S>>
        decreases ops.len()
    {
        if ops.len() == 0 { Seq::empty() } else {
            let earlier = history(ops.drop_last(), group);
            if net(ops.last().edits, group) == 0 { earlier } else { earlier.push(ops.last().step(group)) }
        }
    }

    /// `debits` are exactly the operation's nonzero net changes.
    pub(super) open spec fn lists(debits: Seq<Debit>, edits: Seq<Edit>) -> bool {
        &&& forall|k: int| 0 <= k < debits.len() ==> listed(#[trigger] debits[k], edits)
        &&& forall|j: int, k: int| 0 <= j < k < debits.len() ==> (#[trigger] debits[j]).group != (#[trigger] debits[k]).group
        &&& forall|group: int| #[trigger] net(edits, group) != 0 ==> in_debits(debits, group)
    }

    pub(super) open spec fn listed(debit: Debit, edits: Seq<Edit>) -> bool {
        debit.delta != 0 && debit.delta == net(edits, debit.group as int) && limit(edits, debit.group as int) == Some(debit.max)
    }

    pub(super) open spec fn in_debits(debits: Seq<Debit>, group: int) -> bool {
        exists|k: int| 0 <= k < debits.len() && (#[trigger] debits[k]).group == group
    }

    pub(super) open spec fn ruled<S>(debits: Seq<Debit>, refuses: Seq<bool>, op: Op<S>) -> bool {
        forall|k: int| 0 <= k < debits.len() ==> #[trigger] refuses[k] == op.refuses(debits[k].group as int)
    }

    /// The exposure `ops` leave in a group that opened at `exposure`.
    pub(super) open spec fn level<S>(ops: Seq<Op<S>>, group: int, exposure: int, n: int) -> int
        decreases n
    {
        if n <= 0 { exposure } else { level(ops, group, exposure, n - 1) + net(ops[n - 1].edits, group) }
    }

    /// Operation `n` declared a refusable debit that its own writes and those before it take past the group's maximum.
    pub(super) open spec fn overruns<S>(ops: Seq<Op<S>>, group: int, exposure: int, n: int) -> bool {
        &&& ops[n].refuses(group)
        &&& level(ops, group, exposure, n + 1) > limit(ops[n].edits, group)->0
    }

    pub(super) open spec fn first_overrun<S>(ops: Seq<Op<S>>, group: int, exposure: int, n: int) -> bool {
        &&& 0 <= n < ops.len()
        &&& overruns(ops, group, exposure, n)
        &&& forall|m: int| 0 <= m < n ==> !#[trigger] overruns(ops, group, exposure, m)
    }

    /// Every net change is an i128, as the production sums are.
    pub(super) open spec fn sized<S>(ops: Seq<Op<S>>, group: int) -> bool {
        forall|n: int| 0 <= n < ops.len() ==> i128::MIN <= #[trigger] net(ops[n].edits, group) <= i128::MAX
    }

    proof fn level_prefix<S>(ops: Seq<Op<S>>, group: int, exposure: int, n: int)
        requires 0 <= n < ops.len(),
        ensures level(ops, group, exposure, n) == level(ops.drop_last(), group, exposure, n),
        decreases n,
    {
        if n > 0 { level_prefix(ops, group, exposure, n - 1); }
    }

    /// The history's first crossing is the operations' first overrun, and its opening and final balance are theirs.
    pub(super) proof fn crossing_is_overrun<S>(ops: Seq<Op<S>>, group: int, exposure: int)
        requires sized(ops, group),
        ensures
            exposure + balance(history(ops, group), history(ops, group).len() as int) == level(ops, group, exposure, ops.len() as int),
            (forall|i: int| 0 <= i < history(ops, group).len() ==> !#[trigger] crosses(history(ops, group), exposure, i))
                == (forall|n: int| 0 <= n < ops.len() ==> !#[trigger] overruns(ops, group, exposure, n)),
            forall|i: int| #[trigger] first_at(history(ops, group), exposure, i) ==> exists|n: int|
                #[trigger] first_overrun(ops, group, exposure, n) && history(ops, group)[i] == ops[n].step(group),
        decreases ops.len(),
    {
        let steps = history(ops, group);
        if ops.len() > 0 {
            let earlier = ops.drop_last();
            let (old, last, len) = (history(earlier, group), ops.last(), earlier.len() as int);
            assert(sized(earlier, group)) by {
                assert forall|n: int| 0 <= n < earlier.len() implies i128::MIN <= #[trigger] net(earlier[n].edits, group) <= i128::MAX by {
                    assert(earlier[n] == ops[n]);
                }
            }
            crossing_is_overrun(earlier, group, exposure);
            level_prefix(ops, group, exposure, len);
            assert(i128::MIN <= net(ops[len].edits, group) <= i128::MAX);
            assert forall|n: int| 0 <= n < len implies #[trigger] overruns(ops, group, exposure, n) == overruns(earlier, group, exposure, n) by {
                level_prefix(ops, group, exposure, n);
                assert(earlier[n] == ops[n]);
                assert(level(earlier, group, exposure, n + 1) == level(ops, group, exposure, n + 1));
            }
            let changed = net(last.edits, group) != 0;
            if changed {
                assert(steps == old.push(last.step(group)));
                balance_prefix(old, last.step(group), old.len() as int);
                assert(balance(steps, steps.len() as int) == balance(steps, old.len() as int) + last.step(group).delta);
                assert(crosses(steps, exposure, old.len() as int) == overruns(ops, group, exposure, len));
            } else {
                assert(!overruns(ops, group, exposure, len));
            }
            assert forall|i: int| 0 <= i < old.len() implies #[trigger] crosses(steps, exposure, i) == crosses(old, exposure, i) by {
                if changed { balance_prefix(old, last.step(group), i + 1); }
            }
            same_verdict(ops, group, exposure);
            assert forall|i: int| #[trigger] first_at(steps, exposure, i) implies exists|n: int|
                #[trigger] first_overrun(ops, group, exposure, n) && steps[i] == ops[n].step(group) by {
                if i < old.len() {
                    assert(crosses(old, exposure, i));
                    assert forall|j: int| 0 <= j < i implies !#[trigger] crosses(old, exposure, j) by { assert(!crosses(steps, exposure, j)); }
                    assert(first_at(old, exposure, i));
                    let n = choose|n: int| #[trigger] first_overrun(earlier, group, exposure, n) && old[i] == earlier[n].step(group);
                    assert(overruns(ops, group, exposure, n));
                    assert forall|m: int| 0 <= m < n implies !#[trigger] overruns(ops, group, exposure, m) by {
                        assert(!overruns(earlier, group, exposure, m));
                    }
                    assert(first_overrun(ops, group, exposure, n));
                } else {
                    assert forall|j: int| 0 <= j < old.len() implies !#[trigger] crosses(old, exposure, j) by { assert(!crosses(steps, exposure, j)); }
                    assert forall|m: int| 0 <= m < len implies !#[trigger] overruns(ops, group, exposure, m) by {
                        assert(!overruns(earlier, group, exposure, m));
                    }
                    assert(first_overrun(ops, group, exposure, len));
                }
            }
        }
    }

    proof fn same_verdict<S>(ops: Seq<Op<S>>, group: int, exposure: int)
        requires
            ops.len() > 0,
            ({
                let (steps, old) = (history(ops, group), history(ops.drop_last(), group));
                let len = ops.len() - 1;
                &&& (forall|i: int| 0 <= i < old.len() ==> !#[trigger] crosses(old, exposure, i))
                    == (forall|n: int| 0 <= n < len ==> !#[trigger] overruns(ops.drop_last(), group, exposure, n))
                &&& forall|n: int| 0 <= n < len ==> #[trigger] overruns(ops, group, exposure, n) == overruns(ops.drop_last(), group, exposure, n)
                &&& forall|i: int| 0 <= i < old.len() ==> #[trigger] crosses(steps, exposure, i) == crosses(old, exposure, i)
                &&& if net(ops.last().edits, group) != 0 {
                    crosses(steps, exposure, old.len() as int) == overruns(ops, group, exposure, len)
                } else { !overruns(ops, group, exposure, len) }
            }),
        ensures
            (forall|i: int| 0 <= i < history(ops, group).len() ==> !#[trigger] crosses(history(ops, group), exposure, i))
                == (forall|n: int| 0 <= n < ops.len() ==> !#[trigger] overruns(ops, group, exposure, n)),
    {
        let (steps, old, earlier) = (history(ops, group), history(ops.drop_last(), group), ops.drop_last());
        let len = ops.len() - 1;
        if forall|i: int| 0 <= i < steps.len() ==> !#[trigger] crosses(steps, exposure, i) {
            assert forall|i: int| 0 <= i < old.len() implies !#[trigger] crosses(old, exposure, i) by { assert(!crosses(steps, exposure, i)); }
            assert forall|n: int| 0 <= n < ops.len() implies !#[trigger] overruns(ops, group, exposure, n) by {
                if n < len { assert(!overruns(earlier, group, exposure, n)); }
            }
        }
        if forall|n: int| 0 <= n < ops.len() ==> !#[trigger] overruns(ops, group, exposure, n) {
            assert forall|n: int| 0 <= n < len implies !#[trigger] overruns(earlier, group, exposure, n) by { assert(!overruns(ops, group, exposure, n)); }
            assert forall|i: int| 0 <= i < steps.len() implies !#[trigger] crosses(steps, exposure, i) by {
                if i < old.len() { assert(!crosses(old, exposure, i)); } else { assert(!overruns(ops, group, exposure, len)); }
            }
        }
    }
}

/// One operation's running net change of each group it reaches.
pub(super) struct Changes {
    by_group: BTreeMap<usize, (i128, u64)>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl Changes {
        pub(super) closed spec fn sums(self, edits: Seq<Edit>) -> bool {
            &&& btree_map_wf(&self.by_group)
            &&& declared(edits)
            &&& forall|group: usize| #[trigger] self.by_group@.contains_key(group) == limit(edits, group as int) is Some
            &&& forall|group: usize| #[trigger] self.by_group@.contains_key(group) ==>
                self.by_group@[group].0 == net(edits, group as int) && Some(self.by_group@[group].1) == limit(edits, group as int)
        }
    }

    /// Each entry of the map once.
    spec fn enumerates(all: Seq<(&usize, &(i128, u64))>, map: Map<usize, (i128, u64)>) -> bool {
        &&& forall|k: int| 0 <= k < all.len() ==> map.contains_key(*(#[trigger] all[k]).0) && map[*all[k].0] == *all[k].1
        &&& forall|j: int, k: int| 0 <= j < k < all.len() ==> *(#[trigger] all[j]).0 != *(#[trigger] all[k]).0
        &&& forall|group: usize| #[trigger] map.contains_key(group) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == group
    }

    proof fn usize_keys()
        ensures obeys_cmp::<usize>(), obeys_cmp_concrete_eq::<usize>(), key_obeys_cmp_spec::<usize>(),
    {
        broadcast use {vstd::laws_cmp::group_laws_cmp, vstd::std_specs::btree::group_btree_axioms};
        reveal(obeys_cmp_concrete_eq);
    }

    /// A group no edit reached is unchanged.
    proof fn unreached(edits: Seq<Edit>, group: int)
        ensures limit(edits, group) is None ==> net(edits, group) == 0,
        decreases edits.len(),
    {
        if edits.len() > 0 { unreached(edits.drop_last(), group); }
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, std_specs::btree::{btree_map_wf, key_obeys_cmp_spec}};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Changes {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.sums(Seq::empty())))]
    pub(super) fn new() -> Self { Self { by_group: BTreeMap::new() } }

    /// One write's effect on one total. `None` refuses a sum past i128, or a second maximum for a group.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out.is_some() ==> forall|edits: Seq<Edit>| #[trigger] old(self).sums(edits) ==>
                final(self).sums(edits.push(Edit { max, before, after })),
    ))]
    pub(super) fn replace(&mut self, max: u64, before: Option<Share>, after: Option<Share>) -> Option<()> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost start = *self; }
        if let Some(share) = before { self.add(max, share.group, 0i128.checked_sub(share.quantity)?)?; }
        if let Some(share) = after { self.add(max, share.group, share.quantity)?; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|edits: Seq<Edit>| #[trigger] start.sums(edits) implies self.sums(edits.push(Edit { max, before, after })) by {
                let next = edits.push(Edit { max, before, after });
                assert(next.drop_last() =~= edits);
                assert(next.last() == Edit { max, before, after });
                assert(declared(next)) by {
                    assert forall|i: int, group: int| 0 <= i < next.len() && (names(#[trigger] next[i].before, group) || names(next[i].after, group))
                        implies #[trigger] limit(next, group) == Some(next[i].max) by {
                        if i < edits.len() {
                            assert(next[i] == edits[i]);
                            assert(limit(edits, group) == Some(edits[i].max));
                        } else {
                            assert(start.by_group@.contains_key(group as usize) == limit(edits, group) is Some);
                        }
                    }
                }
                assert forall|group: usize| true implies {
                    &&& #[trigger] self.by_group@.contains_key(group) == limit(next, group as int) is Some
                    &&& self.by_group@.contains_key(group) ==> self.by_group@[group].0 == net(next, group as int)
                        && Some(self.by_group@[group].1) == limit(next, group as int)
                } by {
                    unreached(edits, group as int);
                    assert(start.by_group@.contains_key(group) == limit(edits, group as int) is Some);
                }
            }
        }
        Some(())
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out.is_some() && btree_map_wf(&old(self).by_group) ==> {
                let old = old(self).by_group@;
                &&& btree_map_wf(&final(self).by_group)
                &&& old.contains_key(group) ==> old[group].1 == max && i128::MIN <= old[group].0 + delta <= i128::MAX
                    && final(self).by_group@ == old.insert(group, ((old[group].0 + delta) as i128, old[group].1))
                &&& !old.contains_key(group) ==> final(self).by_group@ == old.insert(group, (delta, max))
            },
    ))]
    fn add(&mut self, max: u64, group: usize, delta: i128) -> Option<()> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { usize_keys(); }
        let change = match self.by_group.get(&group) {
            Some(change) if change.1 == max => (change.0.checked_add(delta)?, max),
            Some(_) => return None,
            None => (delta, max),
        };
        self.by_group.insert(group, change);
        Some(())
    }

    /// The operation's debits: its nonzero net changes and no other.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires exists|edits: Seq<Edit>| #[trigger] self.sums(edits),
        ensures forall|edits: Seq<Edit>| #[trigger] self.sums(edits) ==> lists(out@, edits) && declared(edits),
    ))]
    pub(super) fn debits(&self) -> Vec<Debit> {
        let mut out: Vec<Debit> = Vec::new();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { usize_keys(); }
        let entries = self.by_group.iter();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost all = entries.remaining(); let ghost map = self.by_group@; let ghost mut at: Seq<int> = Seq::empty(); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|k: int| 0 <= k < all.len() implies map.contains_key(*(#[trigger] all[k]).0) && map[*all[k].0] == *all[k].1 by {
                let _ = map.contains_key(*all[k].0);
            }
            assert forall|j: int, k: int| 0 <= j < k < all.len() implies *(#[trigger] all[j]).0 != *(#[trigger] all[k]).0 by {
                if *all[j].0 == *all[k].0 { assert(all[j] == all[k]); }
            }
            assert forall|group: usize| #[trigger] map.contains_key(group) implies
                exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == group by {
                assert(all.contains((&group, &map[group])));
                let k = choose|k: int| 0 <= k < all.len() && all[k] == (&group, &map[group]);
                assert(*all[k].0 == group);
            }
            assert(enumerates(all, map));
        }
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
            invariant
                map == self.by_group@,
                iter.seq() == all, enumerates(all, map),
                at.len() == out@.len(),
                forall|k: int| 0 <= k < at.len() ==> {
                    &&& 0 <= #[trigger] at[k] < iter.index@
                    &&& out@[k].group == *iter.seq()[at[k]].0 && out@[k].delta == iter.seq()[at[k]].1.0 && out@[k].max == iter.seq()[at[k]].1.1
                    &&& out@[k].delta != 0
                },
                forall|j: int, k: int| 0 <= j < k < at.len() ==> #[trigger] at[j] < #[trigger] at[k],
                forall|i: int| 0 <= i < iter.index@ && (#[trigger] iter.seq()[i]).1.0 != 0 ==> at.contains(i),
        ))]
        for (&group, &(delta, max)) in entries {
            if delta != 0 {
                out.push(Debit { group, max, delta });
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let old_at = at;
                    at = at.push(iter.index@ as int);
                    assert forall|i: int| old_at.contains(i) || i == iter.index@ implies #[trigger] at.contains(i) by {
                        if old_at.contains(i) {
                            let k = choose|k: int| 0 <= k < old_at.len() && old_at[k] == i;
                            assert(at[k] == i);
                        } else { assert(at[old_at.len() as int] == i); }
                    }
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|edits: Seq<Edit>| #[trigger] self.sums(edits) implies lists(out@, edits) by {
                assert forall|k: int| 0 <= k < out@.len() implies listed(#[trigger] out@[k], edits) by { assert(map.contains_key(out@[k].group)) by { let _ = at[k]; } }
                assert forall|j: int, k: int| 0 <= j < k < out@.len() implies (#[trigger] out@[j]).group != (#[trigger] out@[k]).group by {
                    assert(at[j] < at[k]);
                }
                assert forall|group: int| #[trigger] net(edits, group) != 0 implies in_debits(out@, group) by {
                    reaches(edits, group);
                    unreached(edits, group);
                    assert(map.contains_key(group as usize));
                }
            }
        }
        out
    }
}

/// The disposition an operation's change is judged with: whether it refuses past the maximum.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        match out {
            Ok(refuses) => {
                &&& refuses == (delta > 0 && client && supplied == Some(BoundDisposition::Refuse))
                &&& delta > 0 ==> if client { supplied is Some && !(tested && supplied == Some(BoundDisposition::OweDebt)) } else { may_owe }
            },
            Err(Unruled::Invalid) => delta > 0 && client && (supplied is None || tested && supplied == Some(BoundDisposition::OweDebt)),
            Err(Unruled::Unauthorized) => delta > 0 && !client && !may_owe,
        },
))]
pub(super) fn rule(delta: i128, client: bool, supplied: Option<BoundDisposition>, tested: bool, may_owe: bool) -> Result<bool, Unruled> {
    if delta <= 0 { return Ok(false); }
    if !client { return if may_owe { Ok(false) } else { Err(Unruled::Unauthorized) }; }
    match supplied {
        Some(BoundDisposition::Refuse) => Ok(true),
        Some(BoundDisposition::OweDebt) if !tested => Ok(false),
        Some(BoundDisposition::OweDebt) | None => Err(Unruled::Invalid),
    }
}

/// How an operation's change of a group is judged.
pub(super) struct Charge {
    /// It refuses past the maximum.
    pub(super) refuses: bool,
    /// A refusal of the group names it.
    pub(super) contributes: bool,
}

/// A bound that a stage is seeding refuses nothing. A group that the fit condition tests is answered there, so no refusal names
/// what raised it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        seeding ==> (out matches Ok(charge) && !charge.refuses && !charge.contributes),
        !seeding ==> match out {
            Ok(charge) => {
                &&& charge.refuses == (delta > 0 && client && supplied == Some(BoundDisposition::Refuse))
                &&& charge.contributes == (delta > 0 && !tested)
                &&& delta > 0 ==> if client { supplied is Some && !(tested && supplied == Some(BoundDisposition::OweDebt)) } else { may_owe }
            },
            Err(Unruled::Invalid) => delta > 0 && client && (supplied is None || tested && supplied == Some(BoundDisposition::OweDebt)),
            Err(Unruled::Unauthorized) => delta > 0 && !client && !may_owe,
        },
))]
pub(super) fn charge(
    seeding: bool, delta: i128, client: bool, supplied: Option<BoundDisposition>, tested: bool, may_owe: bool,
) -> Result<Charge, Unruled> {
    if seeding { return Ok(Charge { refuses: false, contributes: false }); }
    let refuses = rule(delta, client, supplied, tested, may_owe)?;
    Ok(Charge { refuses, contributes: delta > 0 && !tested })
}

/// Every group's history, by group in opening order.
pub(super) struct Histories<S>(Vec<Prefix<S>>);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl<S> Histories<S> {
        pub(super) closed spec fn count(self) -> nat { self.0@.len() }

        /// Each group's summary is of exactly its own steps, and no operation changed a group not opened.
        pub(super) closed spec fn follows(self, ops: Seq<Op<S>>) -> bool {
            &&& forall|group: int| 0 <= group < self.0@.len() ==> (#[trigger] self.0@[group]).summarizes(history(ops, group))
            &&& forall|group: int| !(0 <= group < self.0@.len()) ==> #[trigger] history(ops, group) == Seq::<Step<S>>::empty()
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<S: Copy> Histories<S> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.follows(Seq::empty()), out.count() == 0))]
    pub(super) fn new() -> Self { Self(Vec::new()) }

    /// Opens the next group, which no recorded operation has changed.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out == old(self).count(), final(self).count() == out + 1,
            forall|ops: Seq<Op<S>>| #[trigger] old(self).follows(ops) ==> final(self).follows(ops),
    ))]
    pub(super) fn open(&mut self) -> usize {
        let group = self.0.len();
        self.0.push(Prefix::new());
        group
    }

    /// Appends one operation to the history of each group it changes. `None` refuses a balance past i128.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            final(self).count() == old(self).count(),
            out.is_some() ==> forall|ops: Seq<Op<S>>, op: Op<S>|
                #[trigger] old(self).follows(ops) && op.at == at && #[trigger] lists(debits@, op.edits) && ruled(debits@, refuses@, op)
                    ==> final(self).follows(ops.push(op)),
    ))]
    pub(super) fn record(&mut self, debits: &[Debit], refuses: &[bool], at: S) -> Option<()> {
        if refuses.len() != debits.len() { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost start = self.0@; }
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= debits.len(), refuses.len() == debits.len(), self.0@.len() == start.len(), start == old(self).0@,
                forall|k: int| 0 <= k < i ==> (#[trigger] debits@[k]).group < start.len(),
                forall|ops: Seq<Op<S>>, op: Op<S>, group: int| #![trigger lists(debits@, op.edits), history(ops, group)]
                    0 <= group < start.len() && start[group].summarizes(history(ops, group)) && op.at == at
                        && lists(debits@, op.edits) && ruled(debits@, refuses@, op) ==>
                        self.0@[group].summarizes(if in_debits(debits@.take(i as int), group) { history(ops, group).push(op.step(group)) } else { history(ops, group) }),
            decreases debits.len() - i,
        ))]
        while i < debits.len() {
            let debit = &debits[i];
            if debit.group >= self.0.len() { return None; }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost before = self.0@; let ghost taken = debits@.take(i as int); }
            self.0[debit.group].record(debit.max, debit.delta, refuses[i], at)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let next = debits@.take(i + 1);
                assert(next =~= taken.push(*debit));
                assert forall|ops: Seq<Op<S>>, op: Op<S>, group: int| #![trigger lists(debits@, op.edits), history(ops, group)]
                    0 <= group < start.len() && start[group].summarizes(history(ops, group)) && op.at == at
                        && lists(debits@, op.edits) && ruled(debits@, refuses@, op) implies
                        self.0@[group].summarizes(if in_debits(next, group) { history(ops, group).push(op.step(group)) } else { history(ops, group) }) by {
                    joined(taken, *debit, group);
                    if group == debit.group {
                        assert(!in_debits(taken, group)) by {
                            assert forall|k: int| 0 <= k < taken.len() implies (#[trigger] taken[k]).group != group by { assert(debits@[k].group != debits@[i as int].group); }
                        }
                        assert(listed(debits@[i as int], op.edits));
                        assert(refuses@[i as int] == op.refuses(group));
                        assert(before[group].summarizes(history(ops, group)));
                    } else { assert(self.0@[group] == before[group]); }
                }
            }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(debits@.take(i as int) =~= debits@);
            assert forall|ops: Seq<Op<S>>, op: Op<S>|
                #[trigger] old(self).follows(ops) && op.at == at && #[trigger] lists(debits@, op.edits) && ruled(debits@, refuses@, op)
                implies self.follows(ops.push(op)) by {
                let next = ops.push(op);
                assert(next.drop_last() =~= ops);
                assert forall|group: int| in_debits(debits@, group) == (#[trigger] net(op.edits, group) != 0) by {
                    if in_debits(debits@, group) {
                        let k = choose|k: int| 0 <= k < debits@.len() && (#[trigger] debits@[k]).group == group;
                        assert(listed(debits@[k], op.edits));
                    }
                }
                assert forall|group: int| 0 <= group < self.0@.len() implies (#[trigger] self.0@[group]).summarizes(history(next, group)) by {
                    assert(start[group].summarizes(history(ops, group)));
                    assert(in_debits(debits@, group) == (net(op.edits, group) != 0));
                }
                assert forall|group: int| !(0 <= group < self.0@.len()) implies #[trigger] history(next, group) == Seq::<Step<S>>::empty() by {
                    assert(history(ops, group) == Seq::<Step<S>>::empty());
                    assert(in_debits(debits@, group) == (net(op.edits, group) != 0));
                }
            }
        }
        Some(())
    }

    /// What settlement charges the group: its net change over every recorded operation. `None` for a group never opened.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out.is_some() == (group < self.count()),
            forall|ops: Seq<Op<S>>| #[trigger] self.follows(ops) && group < self.count() ==>
                out == Some(balance(history(ops, group as int), history(ops, group as int).len() as int) as i128)
                    && i128::MIN <= balance(history(ops, group as int), history(ops, group as int).len() as int) <= i128::MAX,
    ))]
    pub(super) fn settled(&self, group: usize) -> Option<i128> {
        if group >= self.0.len() { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|ops: Seq<Op<S>>| #[trigger] self.follows(ops) implies self.0@[group as int].summarizes(history(ops, group as int)) by {}
        }
        Some(self.0[group].total())
    }

    /// The group's first refusable crossing from its opening exposure.
    /// `None` refuses a balance that cannot be stored, or a group never opened.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|ops: Seq<Op<S>>| #[trigger] self.follows(ops) && group < self.count() ==> {
                let steps = history(ops, group as int);
                &&& out.is_some() == bounded(steps, exposure as int)
                &&& out matches Some(None) ==> forall|i: int| 0 <= i < steps.len() ==> !#[trigger] crosses(steps, exposure as int, i)
                &&& out matches Some(Some(found)) ==> exists|i: int| #[trigger] first_at(steps, exposure as int, i)
                    && *found.at == steps[i].at
                    && found.full == (exposure >= steps[i].max)
                    && found.headroom == (if exposure >= steps[i].max { 0 } else { steps[i].max - exposure })
            },
    ))]
    pub(super) fn first(&self, group: usize, exposure: i128) -> Option<Option<Crossing<'_, S>>> {
        if group >= self.0.len() { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|ops: Seq<Op<S>>| #[trigger] self.follows(ops) implies self.0@[group as int].summarizes(history(ops, group as int)) by {}
        }
        self.0[group].first(exposure)
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// A group an edit reaches is a group index.
    proof fn reaches(edits: Seq<Edit>, group: int)
        ensures limit(edits, group) is Some ==> 0 <= group <= usize::MAX,
        decreases edits.len(),
    {
        if edits.len() > 0 { reaches(edits.drop_last(), group); }
    }

    proof fn joined(taken: Seq<Debit>, debit: Debit, group: int)
        ensures in_debits(taken.push(debit), group) == (in_debits(taken, group) || debit.group == group),
    {
        let next = taken.push(debit);
        if in_debits(taken, group) {
            let k = choose|k: int| 0 <= k < taken.len() && (#[trigger] taken[k]).group == group;
            assert(next[k].group == group);
        }
        if debit.group == group { assert(next[taken.len() as int].group == group); }
        if in_debits(next, group) && debit.group != group {
            let k = choose|k: int| 0 <= k < next.len() && (#[trigger] next[k]).group == group;
            assert(taken[k].group == group);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn share(group: usize, quantity: i128) -> Option<Share> { Some(Share { group, quantity }) }

    #[test]
    fn an_operation_debits_only_its_nonzero_net_changes() {
        let mut changes = Changes::new();
        changes.replace(10, share(0, 5), share(1, 5)).unwrap();
        changes.replace(10, share(1, 5), share(2, 7)).unwrap();
        changes.replace(10, None, share(2, -3)).unwrap();
        let debits: Vec<_> = changes.debits().into_iter().map(|debit| (debit.group, debit.max, debit.delta)).collect();
        assert_eq!(debits, [(0, 10, -5), (2, 10, 4)]);
        assert!(changes.replace(20, None, share(2, 1)).is_none(), "one operation writes under one declaration");
        assert!(changes.replace(10, share(3, i128::MIN), None).is_none());
    }

    #[test]
    fn a_seeding_bound_refuses_nothing_and_a_tested_group_names_nothing() {
        let judged = |seeding, delta, client, supplied, tested, may_owe| {
            charge(seeding, delta, client, supplied, tested, may_owe).ok().map(|charge| (charge.refuses, charge.contributes))
        };
        assert_eq!(judged(true, 5, true, None, false, false), Some((false, false)));
        assert_eq!(judged(false, 5, true, None, false, true), None);
        assert_eq!(judged(false, 5, true, Some(BoundDisposition::Refuse), false, false), Some((true, true)));
        assert_eq!(judged(false, 5, true, Some(BoundDisposition::Refuse), true, false), Some((true, false)));
        assert_eq!(judged(false, 5, false, None, false, true), Some((false, true)));
        assert_eq!(judged(false, 5, false, None, false, false), None);
        assert_eq!(judged(false, -5, true, None, false, false), Some((false, false)));
    }

    #[test]
    fn a_history_holds_each_groups_own_operations() {
        let mut histories = Histories::new();
        let groups = [histories.open(), histories.open()];
        for (at, (group, quantity, refuses)) in [(0, 4, true), (1, 9, true), (0, 3, false), (0, 1, true)].into_iter().enumerate() {
            let mut changes = Changes::new();
            changes.replace(5, None, share(groups[group], quantity)).unwrap();
            histories.record(&changes.debits(), &[refuses], at).unwrap();
        }
        assert_eq!(histories.first(groups[0], 0).unwrap().map(|found| *found.at), Some(3));
        assert_eq!(histories.first(groups[1], 0).unwrap().map(|found| *found.at), Some(1));
        assert_eq!((histories.settled(groups[0]), histories.settled(groups[1]), histories.settled(2)), (Some(8), Some(9), None));
        assert!(histories.first(2, 0).is_none());
        assert!(histories.record(&[Debit { group: 2, max: 1, delta: 1 }], &[true], 4).is_none());
    }

    #[test]
    fn a_change_is_ruled_by_its_declared_disposition_or_the_writers_authority() {
        use BoundDisposition::{OweDebt, Refuse};
        assert!(matches!(rule(-1, true, None, true, false), Ok(false)));
        assert!(matches!(rule(1, true, Some(Refuse), true, false), Ok(true)));
        assert!(matches!(rule(1, true, Some(OweDebt), false, true), Ok(false)));
        assert!(matches!(rule(1, true, Some(OweDebt), true, true), Err(Unruled::Invalid)));
        assert!(matches!(rule(1, true, None, false, true), Err(Unruled::Invalid)));
        assert!(matches!(rule(1, false, None, false, true), Ok(false)));
        assert!(matches!(rule(1, false, None, false, false), Err(Unruled::Unauthorized)));
    }
}
