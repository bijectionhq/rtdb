//! The first ordered debit of one group that its opening exposure cannot carry.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// One recorded change: a positive `refuses` debit can cross `max`, and any other change only moves the balance.
    pub(super) struct Step<S> { pub max: u64, pub delta: i128, pub refuses: bool, pub at: S }

    #[verifier::opaque]
    pub(super) open spec fn balance<S>(steps: Seq<Step<S>>, n: int) -> int
        decreases n
    {
        if n <= 0 { 0 } else { balance(steps, n - 1) + steps[n - 1].delta }
    }

    pub(super) open spec fn crosses<S>(steps: Seq<Step<S>>, exposure: int, i: int) -> bool {
        &&& steps[i].delta > 0
        &&& steps[i].refuses
        &&& exposure + balance(steps, i + 1) > steps[i].max
    }

    pub(super) open spec fn storable<S>(steps: Seq<Step<S>>, exposure: int, n: int) -> bool {
        i64::MIN <= exposure + balance(steps, n) <= i64::MAX
    }

    /// The opening and every balance after it are stored as i64.
    pub(super) open spec fn bounded<S>(steps: Seq<Step<S>>, exposure: int) -> bool {
        forall|n: int| 0 <= n <= steps.len() ==> #[trigger] storable(steps, exposure, n)
    }

    pub(super) open spec fn first_at<S>(steps: Seq<Step<S>>, exposure: int, i: int) -> bool {
        &&& 0 <= i < steps.len()
        &&& crosses(steps, exposure, i)
        &&& forall|j: int| 0 <= j < i ==> !#[trigger] crosses(steps, exposure, j)
    }

    /// One more step at the end changes no earlier balance.
    pub(super) proof fn balance_prefix<S>(steps: Seq<Step<S>>, step: Step<S>, n: int)
        requires 0 <= n <= steps.len(),
        ensures balance(steps.push(step), n) == balance(steps, n),
        decreases n,
    {
        reveal(balance);
        if n > 0 { balance_prefix(steps, step, n - 1); }
    }
}

/// The greatest opening exposure that still fits at this particular debit.
struct Candidate<S> {
    ceiling: i128,
    max: u64,
    at: S,
}

/// Summarize before opening the ledger so named groups still take precedence.
/// Extrema include zero (the opening itself) and every non-refusable movement.
pub(super) struct Prefix<S> {
    delta: i128,
    low: i128,
    high: i128,
    candidates: Vec<Candidate<S>>,
}

/// The first debit that does not fit.
pub(super) struct Crossing<'a, S> {
    pub(super) at: &'a S,
    /// The opening alone leaves no room.
    pub(super) full: bool,
    /// The room the opening left under this debit's limit.
    pub(super) headroom: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<S> Prefix<S> {
        spec fn entry(self, steps: Seq<Step<S>>, k: int, i: int) -> bool {
            &&& 0 <= i < steps.len()
            &&& steps[i].delta > 0 && steps[i].refuses
            &&& self.candidates@[k].max == steps[i].max && self.candidates@[k].at == steps[i].at
            &&& self.candidates@[k].ceiling == steps[i].max - balance(steps, i + 1)
        }

        /// Some candidate no later than `i` is at least as tight.
        spec fn covered(self, steps: Seq<Step<S>>, at: Seq<int>, i: int) -> bool {
            steps[i].delta > 0 && steps[i].refuses ==> exists|k: int| 0 <= k < at.len() && #[trigger] at[k] <= i
                && self.candidates@[k].ceiling <= steps[i].max - balance(steps, i + 1)
        }

        spec fn tightens(self) -> bool {
            forall|j: int, k: int| 0 <= j < k < self.candidates@.len() ==>
                (#[trigger] self.candidates@[j]).ceiling > (#[trigger] self.candidates@[k]).ceiling
        }

        spec fn indexes(self, steps: Seq<Step<S>>, at: Seq<int>) -> bool {
            &&& at.len() == self.candidates@.len()
            &&& forall|k: int| 0 <= k < at.len() ==> self.entry(steps, k, #[trigger] at[k])
            &&& forall|j: int, k: int| 0 <= j < k < at.len() ==> #[trigger] at[j] < #[trigger] at[k]
            &&& self.tightens()
            &&& forall|i: int| 0 <= i < steps.len() ==> #[trigger] self.covered(steps, at, i)
        }

        pub(super) closed spec fn summarizes(self, steps: Seq<Step<S>>) -> bool {
            &&& self.delta == balance(steps, steps.len() as int)
            &&& forall|n: int| 0 <= n <= steps.len() ==> self.low <= #[trigger] balance(steps, n) <= self.high
            &&& exists|n: int| 0 <= n <= steps.len() && self.low == #[trigger] balance(steps, n)
            &&& exists|n: int| 0 <= n <= steps.len() && self.high == #[trigger] balance(steps, n)
            &&& exists|at: Seq<int>| #[trigger] self.indexes(steps, at)
        }

        proof fn indexed(before: Self, after: Self, steps: Seq<Step<S>>, step: Step<S>, old_at: Seq<int>)
            requires
                before.indexes(steps, old_at),
                after.delta == balance(steps, steps.len() as int) + step.delta,
                ({
                    let last = before.candidates@.len() - 1;
                    let ceiling = step.max - after.delta;
                    if step.delta > 0 && step.refuses && (last < 0 || ceiling < before.candidates@[last].ceiling) {
                        after.candidates@.len() == last + 2 && after.candidates@.take(last + 1) == before.candidates@
                            && after.candidates@[last + 1].ceiling == ceiling
                            && after.candidates@[last + 1].max == step.max && after.candidates@[last + 1].at == step.at
                    } else { after.candidates@ == before.candidates@ }
                }),
            ensures exists|at: Seq<int>| #[trigger] after.indexes(steps.push(step), at),
        {
            let next = steps.push(step);
            let len = steps.len() as int;
            let grown = after.candidates@.len() > before.candidates@.len();
            let at = if grown { old_at.push(len) } else { old_at };
            balance_prefix(steps, step, len);
            assert(balance(next, len + 1) == balance(next, len) + step.delta) by { reveal(balance); }
            assert forall|k: int| 0 <= k < before.candidates@.len() implies #[trigger] before.candidates@[k] == after.candidates@[k] by {
                if grown { assert(after.candidates@.take(before.candidates@.len() as int)[k] == after.candidates@[k]); }
            }
            assert forall|k: int| 0 <= k < at.len() implies after.entry(next, k, #[trigger] at[k]) by {
                if k < old_at.len() {
                    assert(before.entry(steps, k, old_at[k]));
                    balance_prefix(steps, step, old_at[k] + 1);
                }
            }
            assert(after.tightens()) by {
                assert forall|j: int, k: int| 0 <= j < k < after.candidates@.len() implies
                    (#[trigger] after.candidates@[j]).ceiling > (#[trigger] after.candidates@[k]).ceiling by {
                    let last = before.candidates@.len() - 1;
                    if k <= last { assert(before.candidates@[j].ceiling > before.candidates@[k].ceiling); }
                    else if j < last { assert(before.candidates@[j].ceiling > before.candidates@[last].ceiling); }
                }
            }
            assert forall|i: int| 0 <= i < next.len() implies #[trigger] after.covered(next, at, i) by {
                if next[i].delta > 0 && next[i].refuses {
                    if i < len {
                        assert(before.covered(steps, old_at, i));
                        balance_prefix(steps, step, i + 1);
                        let k = choose|k: int| 0 <= k < old_at.len() && #[trigger] old_at[k] <= i
                            && before.candidates@[k].ceiling <= steps[i].max - balance(steps, i + 1);
                        assert(at[k] <= i);
                        assert(before.candidates@[k] == after.candidates@[k]);
                    } else {
                        let k = at.len() - 1;
                        assert(before.entry(steps, before.candidates@.len() - 1, old_at[before.candidates@.len() - 1]) || grown);
                        assert(at[k] <= i);
                    }
                }
            }
            assert(after.indexes(next, at));
        }

        proof fn recorded(before: Self, after: Self, steps: Seq<Step<S>>, step: Step<S>)
            requires
                before.summarizes(steps),
                after.delta == before.delta + step.delta,
                after.low == (if after.delta < before.low { after.delta } else { before.low }),
                after.high == (if after.delta > before.high { after.delta } else { before.high }),
                ({
                    let last = before.candidates@.len() - 1;
                    let ceiling = step.max - after.delta;
                    if step.delta > 0 && step.refuses && (last < 0 || ceiling < before.candidates@[last].ceiling) {
                        after.candidates@.len() == last + 2 && after.candidates@.take(last + 1) == before.candidates@
                            && after.candidates@[last + 1].ceiling == ceiling
                            && after.candidates@[last + 1].max == step.max && after.candidates@[last + 1].at == step.at
                    } else { after.candidates@ == before.candidates@ }
                }),
            ensures after.summarizes(steps.push(step)),
        {
            let next = steps.push(step);
            let len = steps.len() as int;
            let old_at = choose|at: Seq<int>| #[trigger] before.indexes(steps, at);
            Self::indexed(before, after, steps, step, old_at);
            balance_prefix(steps, step, len);
            assert(balance(next, len + 1) == balance(next, len) + step.delta) by { reveal(balance); }
            let low = choose|n: int| 0 <= n <= len && before.low == #[trigger] balance(steps, n);
            let high = choose|n: int| 0 <= n <= len && before.high == #[trigger] balance(steps, n);
            balance_prefix(steps, step, low);
            balance_prefix(steps, step, high);
            assert forall|n: int| 0 <= n <= next.len() implies after.low <= #[trigger] balance(next, n) <= after.high by {
                if n <= len { balance_prefix(steps, step, n); assert(before.low <= balance(steps, n) <= before.high); }
            }
            assert(after.low == balance(next, if after.delta < before.low { len + 1 } else { low }));
            assert(after.high == balance(next, if after.delta > before.high { len + 1 } else { high }));
        }

        proof fn ranges(self, steps: Seq<Step<S>>, exposure: int)
            requires self.summarizes(steps),
            ensures
                self.tightens(),
                bounded(steps, exposure) == (i64::MIN <= exposure + self.low && exposure + self.high <= i64::MAX),
        {
            let low = choose|n: int| 0 <= n <= steps.len() && self.low == #[trigger] balance(steps, n);
            let high = choose|n: int| 0 <= n <= steps.len() && self.high == #[trigger] balance(steps, n);
            if bounded(steps, exposure) {
                assert(storable(steps, exposure, low) && storable(steps, exposure, high));
            } else {
                let n = choose|n: int| 0 <= n <= steps.len() && !#[trigger] storable(steps, exposure, n);
                assert(self.low <= balance(steps, n) <= self.high);
            }
        }

        proof fn decides(self, steps: Seq<Step<S>>, exposure: int, cut: int)
            requires
                self.summarizes(steps), bounded(steps, exposure), 0 <= cut <= self.candidates@.len(),
                forall|k: int| 0 <= k < cut ==> exposure <= (#[trigger] self.candidates@[k]).ceiling,
                cut < self.candidates@.len() ==> exposure > self.candidates@[cut].ceiling,
            ensures
                cut == self.candidates@.len() ==> forall|i: int| 0 <= i < steps.len() ==> !#[trigger] crosses(steps, exposure, i),
                cut < self.candidates@.len() ==> self.candidates@[cut].max - exposure <= u64::MAX
                    && exists|i: int| #[trigger] first_at(steps, exposure, i)
                        && self.candidates@[cut].at == steps[i].at && self.candidates@[cut].max == steps[i].max,
        {
            let at = choose|at: Seq<int>| #[trigger] self.indexes(steps, at);
            let end = if cut < at.len() { at[cut] } else { steps.len() as int };
            if cut < at.len() { assert(self.entry(steps, cut, at[cut])); }
            assert forall|j: int| 0 <= j < end implies !#[trigger] crosses(steps, exposure, j) by {
                assert(self.covered(steps, at, j));
                if steps[j].delta > 0 && steps[j].refuses {
                    let k = choose|k: int| 0 <= k < at.len() && #[trigger] at[k] <= j
                        && self.candidates@[k].ceiling <= steps[j].max - balance(steps, j + 1);
                    if k > cut { assert(at[cut] < at[k]); }
                    assert(k < cut);
                    assert(exposure <= self.candidates@[k].ceiling);
                }
            }
            if cut < at.len() {
                assert(storable(steps, exposure, 0) && storable(steps, exposure, end + 1));
                assert(balance(steps, 0) == 0) by { reveal(balance); }
                assert(first_at(steps, exposure, end));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> Prefix<S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.summarizes(Seq::empty())))]
    pub(super) fn new() -> Self {
        let out = Self { delta: 0, low: 0, high: 0, candidates: Vec::new() };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(balance(Seq::<Step<S>>::empty(), 0) == 0) by { reveal(balance); }
            assert(out.indexes(Seq::empty(), Seq::empty()));
        }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() ==> forall|steps: Seq<Step<S>>| #[trigger] old(self).summarizes(steps) ==>
                final(self).summarizes(steps.push(Step { max, delta, refuses, at })),
    ))]
    pub(super) fn record(&mut self, max: u64, delta: i128, refuses: bool, at: S) -> Option<()> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; let ghost step = Step { max, delta, refuses, at }; }
        self.delta = self.delta.checked_add(delta)?;
        if self.delta < self.low { self.low = self.delta; }
        if self.delta > self.high { self.high = self.delta; }
        if delta > 0 && refuses {
            let ceiling = i128::from(max).checked_sub(self.delta)?;
            // An opening above a previous, tighter ceiling already failed there.
            let tighter = match self.candidates.last() {
                Some(last) => ceiling < last.ceiling,
                None => true,
            };
            if tighter { self.candidates.push(Candidate { ceiling, max, at }); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.candidates@.take(before.candidates@.len() as int) =~= before.candidates@);
            assert forall|steps: Seq<Step<S>>| #[trigger] before.summarizes(steps) implies self.summarizes(steps.push(step)) by {
                Self::recorded(before, *self, steps, step);
            }
        }
        Some(())
    }

    /// The net change of every recorded debit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|steps: Seq<Step<S>>| #[trigger] self.summarizes(steps) ==> out == balance(steps, steps.len() as int),
    ))]
    pub(super) fn total(&self) -> i128 { self.delta }

    /// The exact ordered decision from the group's opening exposure. `None` refuses a balance that cannot be stored.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|steps: Seq<Step<S>>| #[trigger] self.summarizes(steps) ==> {
                &&& out.is_some() == bounded(steps, exposure as int)
                &&& out matches Some(None) ==> forall|i: int| 0 <= i < steps.len() ==> !#[trigger] crosses(steps, exposure as int, i)
                &&& out matches Some(Some(found)) ==> exists|i: int| #[trigger] first_at(steps, exposure as int, i)
                    && *found.at == steps[i].at
                    && found.full == (exposure >= steps[i].max)
                    && found.headroom == (if exposure >= steps[i].max { 0 } else { steps[i].max - exposure })
            },
    ))]
    pub(super) fn first(&self, exposure: i128) -> Option<Option<Crossing<'_, S>>> {
        let is_storable = is_stored(exposure, self.low) && is_stored(exposure, self.high);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|steps: Seq<Step<S>>| #[trigger] self.summarizes(steps) implies
                self.tightens() && is_storable == bounded(steps, exposure as int) by {
                self.ranges(steps, exposure as int);
            }
        }
        if !is_storable { return None; }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (exposure <= candidate.ceiling)))]
            |candidate: &Candidate<S>| -> bool { exposure <= candidate.ceiling }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|candidate: Candidate<S>| exposure <= candidate.ceiling) }
        let low = cut::partition_point(self.candidates.as_slice(), test);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|steps: Seq<Step<S>>| #[trigger] self.summarizes(steps) implies {
                &&& low == self.candidates@.len() ==> forall|i: int| 0 <= i < steps.len() ==> !#[trigger] crosses(steps, exposure as int, i)
                &&& low < self.candidates@.len() ==> self.candidates@[low as int].max - exposure <= u64::MAX
                    && exists|i: int| #[trigger] first_at(steps, exposure as int, i)
                        && self.candidates@[low as int].at == steps[i].at && self.candidates@[low as int].max == steps[i].max
            } by {
                self.decides(steps, exposure as int, low as int);
            }
        }
        if low == self.candidates.len() { return Some(None); }
        let step = &self.candidates[low];
        let max = i128::from(step.max);
        let full = exposure >= max;
        let headroom = if full { 0 } else { u64::try_from(max.checked_sub(exposure)?).ok()? };
        Some(Some(Crossing { at: &step.at, full, headroom }))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (i64::MIN <= exposure + delta <= i64::MAX)))]
fn is_stored(exposure: i128, delta: i128) -> bool {
    match exposure.checked_add(delta) {
        Some(value) => i128::from(i64::MIN) <= value && value <= i128::from(i64::MAX),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(prefix: &Prefix<usize>, exposure: i128) -> Option<usize> { prefix.first(exposure).unwrap().map(|found| *found.at) }

    #[test]
    fn first_crossing_depends_on_opening_and_each_declarations_limit() {
        let mut prefix = Prefix::new();
        for (i, (max, delta, refuses)) in [
            (10, -3, false), (10, 1, true), (10, -1, false), (10, 1, true), (20, 2, true), (8, 1, true), (8, -1, false),
        ].into_iter().enumerate() {
            prefix.record(max, delta, refuses, i).unwrap();
        }
        assert_eq!(prefix.candidates.len(), 2);
        assert_eq!(at(&prefix, 15), Some(1));
        assert_eq!(at(&prefix, 12), Some(5));
        assert_eq!(at(&prefix, 7), None);
        let found = prefix.first(12).unwrap().unwrap();
        assert!(found.full);
        assert_eq!(found.headroom, 0);
    }

    #[test]
    fn compressed_crossings_match_ordered_debits_including_equal_final_balances() {
        for deltas in [[3, -2, 2, -3], [3, 2, -2, -3], [0, -2, 2, 0], [1, 1, -1, -1]] {
            let mut prefix = Prefix::new();
            let limits = [4, 4, 3, 5];
            let refuses = [false, true, true, true];
            for (i, delta) in deltas.into_iter().enumerate() {
                prefix.record(limits[i], delta, refuses[i], i).unwrap();
            }
            for opening in -4..=6 {
                let mut exposure = opening;
                let first = deltas.into_iter().enumerate().find_map(|(i, delta)| {
                    exposure += delta;
                    (delta > 0 && refuses[i] && exposure > i128::from(limits[i])).then_some(i)
                });
                assert_eq!(at(&prefix, opening), first);
            }
        }
    }

    #[test]
    fn debt_and_later_cancellation_do_not_hide_a_crossing_or_overflow() {
        let mut prefix = Prefix::new();
        prefix.record(10, 12, false, 0).unwrap();
        prefix.record(10, 1, true, 1).unwrap();
        prefix.record(10, -13, false, 2).unwrap();
        assert_eq!(at(&prefix, 0), Some(1));
        assert_eq!(prefix.first(0).unwrap().unwrap().headroom, 10);
        assert!(prefix.first(i128::from(i64::MAX) - 12).is_none());
        assert!(prefix.first(i128::from(i64::MIN) - 1).is_none());
        prefix.record(10, -1, false, 3).unwrap();
        assert!(prefix.first(i128::from(i64::MIN)).is_none());
    }
}
