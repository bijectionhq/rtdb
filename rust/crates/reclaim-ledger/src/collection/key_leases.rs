//! Which erases the key leases of a database still hold. A process can keep a key in memory until its lease ends, so an erase
//! that such a key can still read is not over. Verus area `key_leases`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which erases a punctured or retired upload, image, or payload keyring can still affect until its `L_KEY` lease lapses.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum LeaseScope {
    /// A retired upload whose claim carried `projected` (clean for erases at or below `projected`,
    /// holds erases reflected strictly above `projected`; `0` holds every erase).
    OrphanProjected { projected: u64 },
    /// A retired catalog/root record at `at` (holds erases whose oldest kept root bound is at or above `at`).
    RetirementAt { at: u64 },
    /// An erase-job, unprojected upload, final-retirement, or staged-payload keyring whose lease holds every erase.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone"))]
    Unbounded,
}

/// One witnessed `L_KEY` lease deadline recorded when an upload, image, or staged-payload keyring is punctured or retired.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Lease<D> {
    pub scope: LeaseScope,
    pub lease_deadline: D,
}

/// More scopes than this become one that holds every erase.
pub(super) const MAX_RETIRED_KEY_LEASES: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Reading<D, T> = spec_fn(D) -> T;

pub(super) open spec fn projects<D, T, F: Fn(D) -> T>(f: F, view: Reading<D, T>) -> bool {
    &&& forall|d: D| #[trigger] call_requires(f, (d,))
    &&& forall|d: D, out: T| #[trigger] call_ensures(f, (d,), out) ==> out == view(d)
}

pub(super) open spec fn total<D, T, F: Fn(D) -> T>(f: F) -> bool {
    &&& forall|d: D| #[trigger] call_requires(f, (d,))
    &&& forall|d: D, a: T, b: T| #[trigger] call_ensures(f, (d,), a) && #[trigger] call_ensures(f, (d,), b) ==> a == b
}

pub(super) open spec fn result_of<D, T, F: Fn(D) -> T>(f: F) -> Reading<D, T> {
    |d: D| choose|out: T| call_ensures(f, (d,), out)
}

proof fn total_projects<D, T, F: Fn(D) -> T>(f: F)
    requires total(f),
    ensures projects(f, result_of(f)),
{
    assert forall|d: D, out: T| #[trigger] call_ensures(f, (d,), out) implies out == result_of(f)(d) by {
        assert(exists|y: T| call_ensures(f, (d,), y));
        let c = choose|y: T| call_ensures(f, (d,), y);
        assert(call_ensures(f, (d,), c));
        assert(result_of(f)(d) == c);
    }
}

/// The key can open bytes that an erase reflected at `reflected_at` has to destroy, where the oldest kept root lies at `bound`.
pub open spec fn reaches(scope: LeaseScope, reflected_at: u64, bound: u64) -> bool {
    match scope {
        LeaseScope::Unbounded => true,
        LeaseScope::OrphanProjected { projected } => projected == 0 || projected < reflected_at,
        LeaseScope::RetirementAt { at } => at <= bound,
    }
}

pub(super) open spec fn rank_of(scope: LeaseScope) -> (int, int) {
    match scope {
        LeaseScope::OrphanProjected { projected } => (0, projected as int),
        LeaseScope::RetirementAt { at } => (1, at as int),
        LeaseScope::Unbounded => (2, 0),
    }
}

pub(super) open spec fn before(a: LeaseScope, b: LeaseScope) -> bool {
    rank_of(a).0 < rank_of(b).0 || (rank_of(a).0 == rank_of(b).0 && rank_of(a).1 < rank_of(b).1)
}

/// Each scope stands at most once.
pub(super) open spec fn sorted<D>(rows: Seq<Lease<D>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==> before((#[trigger] rows[i]).scope, (#[trigger] rows[j]).scope)
}

/// `held` holds every erase that `lease` holds, and as long.
pub(super) open spec fn covers<D>(held: Lease<D>, lease: Lease<D>, at: Reading<D, i64>) -> bool {
    (held.scope == lease.scope || held.scope is Unbounded) && at(lease.lease_deadline) <= at(held.lease_deadline)
}

pub(super) open spec fn covered<D>(rows: Seq<Lease<D>>, lease: Lease<D>, at: Reading<D, i64>) -> bool {
    exists|j: int| 0 <= j < rows.len() && covers(#[trigger] rows[j], lease, at)
}

pub(super) open spec fn given<D>(rows: Seq<Lease<D>>, until: D) -> bool {
    exists|j: int| 0 <= j < rows.len() && (#[trigger] rows[j]).lease_deadline == until
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeaseScope {
    /// A destructive use without a projection must hold every erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            scopes@.len() > 0 ==> out@ == scopes@,
            scopes@.len() == 0 ==> out@.len() == 1 && out@[0] is Unbounded,
    ))]
    pub fn covering(scopes: &[Self]) -> &[Self] {
        if scopes.is_empty() { &[Self::Unbounded] } else { scopes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(self, reflected_at, bound)))]
    pub(super) fn holds_erase(self, reflected_at: u64, bound: u64) -> bool {
        match self {
            Self::Unbounded => true,
            Self::OrphanProjected { projected } => projected == 0 || projected < reflected_at,
            Self::RetirementAt { at } => at <= bound,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == rank_of(self).0, out.1 == rank_of(self).1))]
    fn rank(self) -> (u8, u64) {
        match self {
            Self::OrphanProjected { projected } => (0, projected),
            Self::RetirementAt { at } => (1, at),
            Self::Unbounded => (2, 0),
        }
    }
}

/// Where `scope` stands in `rows`, or where it belongs if the second answer is `false`.
/// Probe the last entry first so an ordered run appends with constant lookup work.
/// Bisect the remaining candidates for overlapping updates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sorted(rows@),
    ensures
        out.0 <= rows@.len(),
        out.1 ==> out.0 < rows@.len() && rows@[out.0 as int].scope == scope,
        !out.1 ==> forall|i: int| 0 <= i < out.0 ==> before((#[trigger] rows@[i]).scope, scope),
        !out.1 ==> forall|i: int| out.0 <= i < rows@.len() ==> before(scope, (#[trigger] rows@[i]).scope),
))]
fn place<D: Copy>(rows: &[Lease<D>], scope: LeaseScope) -> (usize, bool) {
    let asked = scope.rank();
    let mut i: usize = 0;
    let mut end = rows.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= end <= rows@.len(), sorted(rows@),
            asked.0 == rank_of(scope).0, asked.1 == rank_of(scope).1,
            forall|k: int| 0 <= k < i ==> before((#[trigger] rows@[k]).scope, scope),
            forall|k: int| end <= k < rows@.len() ==> before(scope, (#[trigger] rows@[k]).scope),
        decreases end - i,
    ))]
    while end - i > 1 {
        let probe = if end == rows.len() { end - 1 } else { i + (end - i) / 2 };
        let held = rows[probe].scope.rank();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(i < probe < end);
            assert forall|k: int| 0 <= k < rows@.len() implies
                (k < probe ==> before((#[trigger] rows@[k]).scope, rows@[probe as int].scope))
                && (k > probe ==> before(rows@[probe as int].scope, rows@[k].scope)) by {}
        }
        if asked.0 < held.0 || (asked.0 == held.0 && asked.1 < held.1) { end = probe; }
        else { i = probe; }
    }
    if i < end {
        let held = rows[i].scope.rank();
        if held.0 == asked.0 && held.1 == asked.1 { return (i, true); }
        if asked.0 < held.0 || (asked.0 == held.0 && asked.1 < held.1) { return (i, false); }
        i += 1;
    }
    (i, false)
}

/// A standing scope keeps its later deadline.
/// Once the distinct live scopes overflow, the merge must return the unbounded maximum.
/// Fold all later deadlines into the final slot, which can widen to Unbounded without disturbing order.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires sorted(old(rows)@), projects(micros, at@),
    ensures
        sorted(final(rows)@),
        final(rows)@.len() <= old(rows)@.len() + 1,
        old(rows)@.len() > MAX_RETIRED_KEY_LEASES ==> final(rows)@.len() == old(rows)@.len(),
        covered(final(rows)@, lease, at@),
        forall|l: Lease<D>| covered(old(rows)@, l, at@) ==> #[trigger] covered(final(rows)@, l, at@),
        forall|d: D| #[trigger] given(final(rows)@, d) ==> given(old(rows)@, d) || d == lease.lease_deadline,
))]
fn keep<D: Copy, M: Fn(D) -> i64>(
    rows: &mut Vec<Lease<D>>, lease: Lease<D>, micros: M, #[cfg(verus_keep_ghost)] at: Ghost<Reading<D, i64>>,
) {
    if rows.len() > MAX_RETIRED_KEY_LEASES {
        let last = rows.len() - 1;
        let held = rows[last].lease_deadline;
        let until = if micros(held) < micros(lease.lease_deadline) { lease.lease_deadline } else { held };
        rows[last] = Lease { scope: LeaseScope::Unbounded, lease_deadline: until };
        #[cfg(verus_keep_ghost)]
        proof! {
            let (was, now) = (old(rows)@, rows@);
            let end = last as int;
            assert(end + 1 == was.len() && now.len() == was.len());
            assert(forall|k: int| 0 <= k < end ==> #[trigger] now[k] == was[k]);
            assert(now[end].scope is Unbounded);
            assert(at@(was[end].lease_deadline) <= at@(now[end].lease_deadline));
            assert forall|a: int, b: int| 0 <= a < b < now.len()
                implies before((#[trigger] now[a]).scope, (#[trigger] now[b]).scope) by {
                assert(before(was[a].scope, was[b].scope));
                if b == end { assert(before(was[a].scope, LeaseScope::Unbounded)); }
            }
            assert(covers(now[end], lease, at@));
            assert(covered(now, lease, at@));
            assert forall|l: Lease<D>| covered(was, l, at@) implies #[trigger] covered(now, l, at@) by {
                let j = choose|j: int| 0 <= j < was.len() && covers(#[trigger] was[j], l, at@);
                assert(covers(now[j], l, at@));
            }
            assert forall|d: D| #[trigger] given(now, d) implies given(was, d) || d == lease.lease_deadline by {
                let k = choose|k: int| 0 <= k < now.len() && (#[trigger] now[k]).lease_deadline == d;
                assert(was[k].lease_deadline == d || d == lease.lease_deadline);
            }
        }
        return;
    }
    let (i, stands) = place(rows.as_slice(), lease.scope);
    if !stands {
        rows.insert(i, lease);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (was, now) = (old(rows)@, rows@);
            assert(now[i as int] == lease);
            assert(covers(now[i as int], lease, at@));
            assert forall|l: Lease<D>| covered(was, l, at@) implies #[trigger] covered(now, l, at@) by {
                let j = choose|j: int| 0 <= j < was.len() && covers(#[trigger] was[j], l, at@);
                let k = if j < i { j } else { j + 1 };
                assert(now[k] == was[j]);
            }
            assert forall|d: D| #[trigger] given(now, d) implies given(was, d) || d == lease.lease_deadline by {
                let k = choose|k: int| 0 <= k < now.len() && (#[trigger] now[k]).lease_deadline == d;
                if k < i { assert(now[k] == was[k]); } else if k > i { assert(now[k] == was[k - 1]); }
            }
            assert forall|a: int, b: int| 0 <= a < b < now.len()
                implies before((#[trigger] now[a]).scope, (#[trigger] now[b]).scope) by {
                if a < i { assert(now[a] == was[a]); } else if a > i { assert(now[a] == was[a - 1]); }
                if b < i { assert(now[b] == was[b]); } else if b > i { assert(now[b] == was[b - 1]); }
            }
        }
        return;
    }
    let later = micros(rows[i].lease_deadline) < micros(lease.lease_deadline);
    if later { rows[i] = lease; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (was, now) = (old(rows)@, rows@);
        assert(now.len() == was.len());
        assert(forall|k: int| 0 <= k < now.len() && k != i ==> #[trigger] now[k] == was[k]);
        assert(now[i as int].scope == was[i as int].scope);
        if covers(now[i as int], lease, at@) { assert(covered(now, lease, at@)); }
        assert forall|l: Lease<D>| covered(was, l, at@) implies #[trigger] covered(now, l, at@) by {
            let j = choose|j: int| 0 <= j < was.len() && covers(#[trigger] was[j], l, at@);
            assert(covers(now[j], l, at@));
        }
        assert forall|d: D| #[trigger] given(now, d) implies given(was, d) || d == lease.lease_deadline by {
            let k = choose|k: int| 0 <= k < now.len() && (#[trigger] now[k]).lease_deadline == d;
            assert(k != i ==> was[k].lease_deadline == d);
            assert(was[i as int].lease_deadline == now[i as int].lease_deadline || now[i as int] == lease);
        }
    }
}

/// The latest deadline of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(micros),
    ensures
        out is None <==> rows@.len() == 0,
        out matches Some(last) ==> given(rows@, last)
            && forall|i: int| 0 <= i < rows@.len() ==> result_of(micros)((#[trigger] rows@[i]).lease_deadline) <= result_of(micros)(last),
))]
pub(super) fn latest<D: Copy, M: Fn(D) -> i64>(
    rows: &[Lease<D>], micros: M,
) -> Option<D> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at: Reading<D, i64> = result_of(micros); }
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(micros); }
    if rows.is_empty() { return None; }
    let mut last = rows[0].lease_deadline;
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i <= rows@.len(), projects(micros, at), given(rows@, last),
            forall|k: int| 0 <= k < i ==> at((#[trigger] rows@[k]).lease_deadline) <= at(last),
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        let next = rows[i].lease_deadline;
        if micros(last) < micros(next) { last = next; }
        i += 1;
    }
    Some(last)
}

/// `held` without the leases that `past` calls ended, and all of `incoming`. Each scope stands once, with its latest deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(past), total(micros),
    ensures
        sorted(out@),
        out@.len() <= MAX_RETIRED_KEY_LEASES,
        forall|i: int| 0 <= i < held@.len() && !result_of(past)((#[trigger] held@[i]).lease_deadline) ==> covered(out@, held@[i], result_of(micros)),
        forall|i: int| 0 <= i < incoming@.len() ==> covered(out@, #[trigger] incoming@[i], result_of(micros)),
        forall|d: D| #[trigger] given(out@, d) ==> given(held@, d) || given(incoming@, d),
))]
pub(super) fn merged<D: Copy, P: Fn(D) -> bool, M: Fn(D) -> i64 + Copy>(
    held: &[Lease<D>], incoming: &[Lease<D>], past: P, micros: M,
) -> Vec<Lease<D>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost ended: Reading<D, bool> = result_of(past); }
    #[cfg(verus_keep_ghost)]
    let at: Ghost<Reading<D, i64>> = verus_exec_expr! { Ghost(result_of(micros)) };
    #[cfg(verus_keep_ghost)]
    proof! {
        total_projects(past);
        total_projects(micros);
    }
    let capacity = held.len().saturating_add(incoming.len()).min(MAX_RETIRED_KEY_LEASES + 1);
    let mut rows: Vec<Lease<D>> = Vec::with_capacity(capacity);
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(), projects(past, ended), projects(micros, at@), sorted(rows@),
            rows@.len() <= MAX_RETIRED_KEY_LEASES + 1,
            forall|k: int| 0 <= k < i && !ended((#[trigger] held@[k]).lease_deadline) ==> covered(rows@, held@[k], at@),
            forall|d: D| #[trigger] given(rows@, d) ==> given(held@, d),
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        let lease = held[i];
        if !past(lease.lease_deadline) { keep(&mut rows, lease, micros, #[cfg(verus_keep_ghost)] at); }
        i += 1;
    }
    let mut j: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            j <= incoming@.len(), projects(micros, at@), sorted(rows@),
            rows@.len() <= MAX_RETIRED_KEY_LEASES + 1,
            forall|k: int| 0 <= k < held@.len() && !ended((#[trigger] held@[k]).lease_deadline) ==> covered(rows@, held@[k], at@),
            forall|k: int| 0 <= k < j ==> covered(rows@, #[trigger] incoming@[k], at@),
            forall|d: D| #[trigger] given(rows@, d) ==> given(held@, d) || given(incoming@, d),
        decreases incoming@.len() - j,
    ))]
    while j < incoming.len() {
        keep(&mut rows, incoming[j], micros, #[cfg(verus_keep_ghost)] at);
        j += 1;
    }
    if rows.len() <= MAX_RETIRED_KEY_LEASES { return rows; }
    let Some(last) = latest(rows.as_slice(), micros) else { return rows };
    let mut one: Vec<Lease<D>> = Vec::new();
    one.push(Lease { scope: LeaseScope::Unbounded, lease_deadline: last });
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(one@[0].lease_deadline == last);
        assert forall|l: Lease<D>| covered(rows@, l, at@) implies #[trigger] covered(one@, l, at@) by {
            let k = choose|k: int| 0 <= k < rows@.len() && covers(#[trigger] rows@[k], l, at@);
            assert(at@(rows@[k].lease_deadline) <= at@(last));
            assert(covers(one@[0], l, at@));
        }
    }
    one
}

/// Whether an erase reflected at `reflected_at` still waits, where the oldest kept root lies at `bound`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(past),
    ensures out <==> exists|i: int| 0 <= i < rows@.len() && reaches((#[trigger] rows@[i]).scope, reflected_at, bound)
        && !result_of(past)(rows@[i].lease_deadline),
))]
pub(super) fn erase_waits<D: Copy, P: Fn(D) -> bool>(
    rows: &[Lease<D>], reflected_at: u64, bound: u64, past: P,
) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost ended: Reading<D, bool> = result_of(past); }
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(past); }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(), projects(past, ended),
            forall|k: int| 0 <= k < i ==> !reaches((#[trigger] rows@[k]).scope, reflected_at, bound) || ended(rows@[k].lease_deadline),
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        if rows[i].scope.holds_erase(reflected_at, bound) && !past(rows[i].lease_deadline) { return true; }
        i += 1;
    }
    false
}

/// Whether a lease that holds every erase still runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(past),
    ensures out <==> exists|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).scope is Unbounded
        && !result_of(past)(rows@[i].lease_deadline),
))]
pub(super) fn every_erase_waits<D: Copy, P: Fn(D) -> bool>(
    rows: &[Lease<D>], past: P,
) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost ended: Reading<D, bool> = result_of(past); }
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(past); }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(), projects(past, ended),
            forall|k: int| 0 <= k < i ==> !((#[trigger] rows@[k]).scope is Unbounded) || ended(rows@[k].lease_deadline),
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        if matches!(rows[i].scope, LeaseScope::Unbounded) && !past(rows[i].lease_deadline) { return true; }
        i += 1;
    }
    false
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn lease_placement_finds_every_hit_and_gap_across_scope_classes() {
        let scopes = |n| [LeaseScope::OrphanProjected { projected: n }, LeaseScope::RetirementAt { at: n }];
        let mut rows: Vec<_> = (0..32).flat_map(|i| scopes(2 * i))
            .chain([LeaseScope::Unbounded]).map(|scope| Lease { scope, lease_deadline: 1 }).collect();
        rows.sort_by_key(|lease| lease.scope);
        for n in 0..=rows.len() {
            let prefix = &rows[..n];
            for scope in (0..=64).chain([u64::MAX]).flat_map(scopes).chain([LeaseScope::Unbounded]) {
                let i = prefix.partition_point(|held| held.scope < scope);
                assert_eq!(place(prefix, scope), (i, prefix.get(i).is_some_and(|held| held.scope == scope)));
            }
        }
    }

    fn by_scope(held: &[Lease<i64>], incoming: &[Lease<i64>]) -> Vec<Lease<i64>> {
        let mut deadlines = std::collections::BTreeMap::new();
        for lease in held.iter().filter(|lease| lease.lease_deadline > 0).chain(incoming) {
            let deadline = deadlines.entry(lease.scope).or_insert(lease.lease_deadline);
            *deadline = (*deadline).max(lease.lease_deadline);
        }
        if deadlines.len() > MAX_RETIRED_KEY_LEASES {
            return vec![Lease { scope: LeaseScope::Unbounded, lease_deadline: *deadlines.values().max().unwrap() }];
        }
        deadlines.into_iter().map(|(scope, lease_deadline)| Lease { scope, lease_deadline }).collect()
    }

    #[test]
    fn overflow_keeps_one_extra_slot_and_every_later_deadline_counts() {
        let mut rows = Vec::new();
        let mut leases: Vec<_> = (0..4096).rev().map(|at| Lease {
            scope: LeaseScope::RetirementAt { at }, lease_deadline: 1 + at as i64,
        }).collect();
        leases.push(Lease { scope: LeaseScope::Unbounded, lease_deadline: i64::MIN });
        assert_eq!(merged(&[], &leases, |_| false, |time| time), by_scope(&[], &leases));
        leases.push(Lease { scope: leases[0].scope, lease_deadline: i64::MAX });
        for (i, &lease) in leases.iter().enumerate() {
            keep(&mut rows, lease, |time| time);
            assert_eq!(rows.len(), (i + 1).min(MAX_RETIRED_KEY_LEASES + 1));
            assert!(rows.windows(2).all(|pair| pair[0].scope < pair[1].scope));
        }
        assert_eq!(latest(&rows, |time| time), Some(i64::MAX));
        for split in [0, MAX_RETIRED_KEY_LEASES, MAX_RETIRED_KEY_LEASES + 1, 2000, leases.len()] {
            let (held, incoming) = leases.split_at(split);
            assert_eq!(merged(held, incoming, |time| time <= 0, |time| time), by_scope(held, incoming));
        }
    }

    #[test]
    fn only_distinct_surviving_scopes_count_toward_the_lease_limit() {
        let mut leases: Vec<_> = (0..MAX_RETIRED_KEY_LEASES as u64).map(|projected| Lease {
            scope: LeaseScope::OrphanProjected { projected }, lease_deadline: 7,
        }).collect();
        let mut incoming = leases.clone();
        incoming.reverse();
        incoming[0].lease_deadline = 19;
        leases.push(Lease { scope: LeaseScope::RetirementAt { at: 0 }, lease_deadline: 0 });
        for count in [0, 1, MAX_RETIRED_KEY_LEASES, leases.len()] {
            let held = &leases[..count];
            assert_eq!(merged(held, &incoming, |time| time <= 0, |time| time), by_scope(held, &incoming));
        }
        incoming.push(Lease { scope: LeaseScope::RetirementAt { at: 0 }, lease_deadline: 0 });
        assert_eq!(merged(&leases, &incoming, |time| time <= 0, |time| time), by_scope(&leases, &incoming));
    }
}
