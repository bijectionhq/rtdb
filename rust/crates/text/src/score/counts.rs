//! Signed corpus counts shared by publication and rank stability.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Corpus totals in the read's term order, shared by scoring, ranked snapshots and stability witnesses.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TextStatistics {
    pub documents: i128,
    pub length: i128,
    pub frequencies: Vec<i128>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct TextBounds {
    pub(super) documents: CountBand,
    pub(super) length: CountBand,
    pub(super) frequencies: Vec<CountBand>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct CountBand {
    pub(super) min: i128,
    pub(super) max: i128,
}

/// Moving from the last retained row towards the front of the ranking.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Climb<B> {
    Tied,
    Above(B),
    Unproved,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn radius(value: int, divisor: int) -> int {
    if value < 0 || value / divisor < 1 { 1 } else { value / divisor }
}

pub(super) open spec fn band_at(band: CountBand, value: int, divisor: int) -> bool {
    let r = radius(value, divisor);
    &&& band.min == if value < r { 0int } else { value - r }
    &&& band.max == if value + r > i128::MAX { i128::MAX as int } else { value + r }
}

pub(super) open spec fn valid(stats: &TextStatistics) -> bool {
    stats.documents >= 0 && stats.length >= 0 && forall|i: int| 0 <= i < stats.frequencies@.len()
        ==> 0 <= #[trigger] stats.frequencies@[i] <= stats.documents
}

pub(super) open spec fn retained_count(prefix: usize, candidates: usize) -> usize {
    if candidates <= prefix { candidates } else { prefix }
}

pub(super) open spec fn certifies(tied: bool, separated: Option<bool>) -> bool {
    tied || separated == Some(true)
}

/// One comparison of the last retained row with this particular outsider.
pub(super) open spec fn compared<T, F: Fn(&T) -> (bool, Option<bool>)>(check: F, row: &T, accepted: bool) -> bool {
    exists|answer: (bool, Option<bool>)| #[trigger] call_ensures(check, (row,), answer)
        && certifies(answer.0, answer.1) == accepted
}

pub(super) open spec fn climbed<B>(tied: bool, score: Option<(bool, B)>) -> Climb<B> {
    if tied { Climb::Tied } else {
        match score {
            Some((true, upper)) => Climb::Above(upper),
            _ => Climb::Unproved,
        }
    }
}

/// One comparison either carries the prior winner through a tie, replaces it, or stops the walk.
pub(super) open spec fn compared_winner<T, B, F: Fn(&T, &T, B) -> (bool, Option<(bool, B)>)>(
    check: F, candidate: &T, prior: (&T, B), result: Option<(&T, B)>,
) -> bool {
    exists|answer: (bool, Option<(bool, B)>)| #[trigger] call_ensures(check, (candidate, prior.0, prior.1), answer)
        && result == match climbed(answer.0, answer.1) {
            Climb::Tied => Some(prior),
            Climb::Above(high) => Some((candidate, high)),
            Climb::Unproved => None,
        }
}

pub(super) open spec fn winner_step<T, B, F: Fn(&T, &T, B) -> (bool, Option<(bool, B)>)>(
    check: F, rows: Seq<T>, trail: Seq<(&T, B)>, k: int,
) -> bool {
    compared_winner(check, &rows[rows.len() - 1 - k], trail[k], Some(trail[k + 1]))
}

/// Each entry after the last retained row records the bound for the next comparison to its left.
pub(super) open spec fn climbed_suffix<T, B, F: Fn(&T, &T, B) -> (bool, Option<(bool, B)>)>(
    check: F, rows: Seq<T>, first: int, last: &T, initial: B, trail: Seq<(&T, B)>,
) -> bool {
    &&& 0 <= first <= rows.len()
    &&& trail.len() == rows.len() - first + 1
    &&& trail[0] == (last, initial)
    &&& forall|k: int| 0 <= k < trail.len() - 1 ==> #[trigger] winner_step(check, rows, trail, k)
}

pub(super) open spec fn corners(length: (i128, i128), documents: (i128, i128)) -> ((i128, i128), (i128, i128)) {
    ((length.0, documents.1), (length.1, documents.0))
}

pub(super) open spec fn lowest(least: i128, held: (i128, i128)) -> Option<(i128, i128)> {
    if held.0 == 0 { None } else { Some((least, held.1)) }
}

pub(super) open spec fn highest(most: i128, held: (i128, i128)) -> (i128, i128) {
    (most, held.0)
}

pub(super) open spec fn ordered_grid(grid: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < grid.len() ==> #[trigger] grid[i] <= #[trigger] grid[j]
}

pub(super) open spec fn paired_terms(width: usize, count: nat) -> int {
    if width < count { width as int } else { count as int }
}

/// Slot i adds its own contribution to the rounded total through slot i - 1.
pub(super) open spec fn scored_slot<S, F: Fn(S, usize, u32, u32) -> S>(
    add: F, frequencies: Seq<u32>, length: u32, totals: Seq<S>, i: int,
) -> bool {
    call_ensures(add, (totals[i], i as usize, frequencies[i], length), totals[i + 1])
}

pub(super) open spec fn scored_through<S, F: Fn(S, usize, u32, u32) -> S>(
    add: F, frequencies: Seq<u32>, length: u32, zero: S, terms: int, totals: Seq<S>,
) -> bool {
    &&& 0 <= terms <= frequencies.len()
    &&& totals.len() == terms + 1
    &&& totals[0] == zero
    &&& forall|i: int| 0 <= i < terms ==> #[trigger] scored_slot(add, frequencies, length, totals, i)
}

pub(super) open spec fn in_bands(bounds: &TextBounds, now: &TextStatistics, terms: usize) -> bool {
    &&& valid(now)
    &&& now.frequencies@.len() == terms
    &&& bounds.frequencies@.len() == terms
    &&& bounds.documents.min <= now.documents <= bounds.documents.max
    &&& forall|i: int| 0 <= i < terms ==>
        bounds.frequencies@[i].min <= #[trigger] now.frequencies@[i] <= bounds.frequencies@[i].max
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CountBand {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires divisor > 0,
        ensures band_at(out, value as int, divisor as int),
    ))]
    pub(super) fn around(value: i128, divisor: i128) -> Self {
        let quotient = if value < 0 {
            0
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                let n = value as int;
                let d = divisor as int;
                vstd::arithmetic::div_mod::lemma_fundamental_div_mod(n, d);
                vstd::arithmetic::div_mod::lemma_mod_pos_bound(n, d);
                assert(0 <= n / d <= n) by (nonlinear_arith)
                    requires n == d * (n / d) + n % d, 0 <= n % d < d, d >= 1, n >= 0;
            }
            (value as u128 / divisor as u128) as i128
        };
        let radius = if quotient < 1 { 1 } else { quotient };
        let min = if value < radius { 0 } else { value - radius };
        let max = match value.checked_add(radius) {
            Some(end) => end,
            None => i128::MAX,
        };
        Self { min, max }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> self.min <= value <= self.max,
    ))]
    pub(super) fn contains(self, value: i128) -> bool { self.min <= value && value <= self.max }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.min == 0)))]
    pub(super) fn zero_lower_weight(self) -> bool { self.min == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents >= 0 && length >= 0 &&
        forall|i: int| 0 <= i < frequencies@.len() ==> 0 <= #[trigger] frequencies@[i] <= documents),
))]
pub(super) fn valid_counts(documents: i128, length: i128, frequencies: &[i128]) -> bool {
    if documents < 0 || length < 0 { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= frequencies@.len(),
            documents >= 0, length >= 0,
            forall|i: int| 0 <= i < at ==> 0 <= #[trigger] frequencies@[i] <= documents,
        decreases frequencies@.len() - at,
    ))]
    while at < frequencies.len() {
        let frequency = frequencies[at];
        if frequency < 0 || frequency > documents { return false; }
        at += 1;
    }
    true
}

/// Each term needs exactly one band in the same position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (frequencies@.len() == bands@.len() &&
        forall|i: int| 0 <= i < frequencies@.len() ==>
        bands@[i].min <= #[trigger] frequencies@[i] <= bands@[i].max),
))]
pub(super) fn within_bands(frequencies: &[i128], bands: &[CountBand]) -> bool {
    if frequencies.len() != bands.len() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= frequencies@.len(), frequencies@.len() == bands@.len(),
            forall|i: int| 0 <= i < at ==> bands@[i].min <= #[trigger] frequencies@[i] <= bands@[i].max,
        decreases frequencies@.len() - at,
    ))]
    while at < frequencies.len() {
        if !bands[at].contains(frequencies[at]) { return false; }
        at += 1;
    }
    true
}

/// The greatest stored length at or below the token count, or zero below the first entry.
/// Compare at the width of the count so a long document cannot wrap into a shorter bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= tokens,
    out == 0 || (exists|i: int| 0 <= i < grid@.len() && #[trigger] grid@[i] == out),
    ordered_grid(grid@) ==> (forall|i: int| 0 <= i < grid@.len() && #[trigger] grid@[i] <= tokens ==> grid@[i] <= out),
))]
pub(super) fn floor_length(grid: &[u32], tokens: usize) -> u32 {
    let mut lo = 0usize;
    let mut hi = grid.len();
    let mut best = 0u32;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lo <= hi <= grid@.len(), best <= tokens,
            best == 0 || (exists|i: int| 0 <= i < grid@.len() && #[trigger] grid@[i] == best),
            ordered_grid(grid@) ==> (forall|i: int| 0 <= i < lo ==> #[trigger] grid@[i] <= best),
            ordered_grid(grid@) ==> (forall|i: int| hi <= i < grid@.len() ==> #[trigger] grid@[i] > tokens),
        decreases hi - lo,
    ))]
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let length = grid[mid];
        if (length as usize) <= tokens {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(grid@[mid as int] == length);
                if ordered_grid(grid@) {
                    assert forall|i: int| 0 <= i <= mid implies #[trigger] grid@[i] <= length by {
                        assert(grid@[i] <= grid@[mid as int]);
                    }
                }
            }
            best = length;
            lo = mid + 1;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(length > tokens);
                if ordered_grid(grid@) {
                    assert forall|i: int| mid <= i < grid@.len() implies #[trigger] grid@[i] > tokens by {
                        assert(grid@[mid as int] <= grid@[i]);
                    }
                }
            }
            hi = mid;
        }
    }
    best
}

/// Only paired term slots contribute, in order, even when the frequency and weight widths differ.
/// No reassociation of the scorer's rounded additions is valid here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|total: S, i: usize| i < width && i < frequencies@.len() ==>
        #[trigger] call_requires(add, (total, i, frequencies@[i as int], length)),
    ensures exists|totals: Seq<S>| #[trigger] scored_through(add, frequencies@, length, zero,
        paired_terms(width, frequencies@.len()), totals)
        && totals.last() == out,
))]
pub(super) fn score_terms<S: Copy, F: Fn(S, usize, u32, u32) -> S>(
    frequencies: &[u32], width: usize, length: u32, zero: S, add: F,
) -> S {
    let mut total = zero;
    let mut term = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut totals = seq![zero]; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            term <= width, term <= frequencies@.len(),
            forall|sum: S, i: usize| i < width && i < frequencies@.len() ==>
                #[trigger] call_requires(add, (sum, i, frequencies@[i as int], length)),
            scored_through(add, frequencies@, length, zero, term as int, totals),
            totals.last() == total,
        decreases width - term,
    ))]
    while term < width && term < frequencies.len() {
        total = add(total, term, frequencies[term], length);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = totals;
            assert(call_ensures(add, (before.last(), term, frequencies@[term as int], length), total));
            totals = before.push(total);
            assert forall|i: int| 0 <= i <= term implies #[trigger] scored_slot(add, frequencies@, length, totals, i) by {
                if i < term {
                    assert(scored_slot(add, frequencies@, length, before, i));
                } else {
                    assert(totals[i] == before.last() && totals[i + 1] == total);
                    assert(i as usize == term);
                }
            }
        }
        term += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(term == paired_terms(width, frequencies@.len()));
    }
    total
}

/// A term absent from the document needs no lookup, even for an empty list of weights.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if frequency == 0 { None } else { Some(term) },
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.slot
pub(super) fn term_index(term: usize, frequency: u32) -> Option<usize> {
    if frequency == 0 { None } else { Some(term) }
}

/// Both signs of zero suppress the contribution. Carry every other weight bit for bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bits == 0 || bits == 9223372036854775808u64 { None } else { Some(bits) },
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.contributing
pub(super) fn nonzero_weight(bits: u64) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof! { assert((1u64 << 63) == 9223372036854775808u64) by (bit_vector); }
    if bits == 0 || bits == 1u64 << 63 { None } else { Some(bits) }
}

/// The scorer compares against zero, so positive infinity passes but neither zero nor any NaN does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0u64 < bits && bits <= 9218868437227405312u64),
))]
// lean-link: text_scoring = RTDB.Query.Binary64.strictlyPositive
pub(super) fn positive_average(bits: u64) -> bool {
    0 < bits && bits <= 9218868437227405312
}

/// Missing and nonpositive averages both select unit normalization.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match average {
        Some(bits) => if 0 < bits <= 0x7ff0_0000_0000_0000u64 { Some(bits) } else { None },
        None => None,
    },
))]
pub(super) fn normalizer(average: Option<u64>) -> Option<u64> {
    match average {
        Some(bits) => if positive_average(bits) { Some(bits) } else { None },
        None => None,
    }
}

/// Published axes can drift independently. The IDF numerator uses at least the term frequency.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if documents < frequency { frequency } else { documents },
        frequency >= 0 ==> 0 <= out - frequency <= i128::MAX,
))]
pub(super) fn idf_documents(documents: i128, frequency: i128) -> i128 {
    if documents < frequency { frequency } else { documents }
}

/// A nonempty candidate list needs positive totals and a valid frequency for every term.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents > 0 && length > 0 &&
        forall|i: int| 0 <= i < frequencies@.len() ==> 0 <= #[trigger] frequencies@[i] <= documents),
))]
pub(super) fn can_center(documents: i128, length: i128, frequencies: &[i128]) -> bool {
    documents > 0 && length > 0 && valid_counts(documents, length, frequencies)
}

/// Candidate positions after the retained prefix are unordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prefix < candidates { prefix } else { candidates },
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.retainedSize
pub(super) fn retained(prefix: usize, candidates: usize) -> usize {
    if prefix < candidates { prefix } else { candidates }
}

/// The weakest winner separates all earlier winners from the complete outsider suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prefix <= candidates@.len(),
    ensures
        out is None <==> prefix == 0,
        out matches Some(parts) ==> {
            &&& 0 < prefix
            &&& parts.0@ == candidates@.subrange(0, prefix - 1)
            &&& *parts.1 == candidates@[prefix - 1]
            &&& parts.2@ == candidates@.subrange(prefix as int, candidates@.len() as int)
        },
))]
pub(super) fn rank_partition<T>(candidates: &[T], prefix: usize) -> Option<(&[T], &T, &[T])> {
    if prefix == 0 { return None; }
    let last = prefix - 1;
    Some((&candidates[..last], &candidates[last], &candidates[prefix..]))
}

/// A refusal witnesses the first failed comparison. Success covers every outsider, in any input order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|row: &T| #[trigger] call_requires(check, (row,)),
    ensures
        out ==> forall|i: int| 0 <= i < rows@.len() ==> compared(check, &#[trigger] rows@[i], true),
        !out ==> exists|i: int| 0 <= i < rows@.len() && compared(check, &#[trigger] rows@[i], false)
            && forall|j: int| 0 <= j < i ==> compared(check, &#[trigger] rows@[j], true),
))]
pub(super) fn every_outsider<T, F: Fn(&T) -> (bool, Option<bool>)>(rows: &[T], check: F) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            forall|row: &T| #[trigger] call_requires(check, (row,)),
            forall|i: int| 0 <= i < at ==> compared(check, &#[trigger] rows@[i], true),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let answer = check(&rows[at]);
        let accepted = keeps_order(answer.0, answer.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(check, (&rows@[at as int],), answer));
            assert(compared(check, &rows@[at as int], accepted));
        }
        if !accepted { return false; }
        at += 1;
    }
    true
}

/// Equal scoring inputs need no interval comparison. Any other pair needs strict separation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match separated { Some(strict) => tied || strict, None => tied },
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.pairSafe
pub(super) fn keeps_order(tied: bool, separated: Option<bool>) -> bool {
    match separated {
        Some(above) => tied || above,
        None => tied,
    }
}

/// A tie keeps the next bound. A strict win installs the winner's upper bound for the next comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == climbed(tied, score)))]
pub(super) fn climb<B>(tied: bool, score: Option<(bool, B)>) -> Climb<B> {
    if tied { return Climb::Tied; }
    match score {
        Some((true, upper)) => Climb::Above(upper),
        Some((false, _)) | None => Climb::Unproved,
    }
}

/// Compare every earlier winner, starting just before the last retained row.
/// A refusal identifies the candidate that failed after a successful suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|candidate: &T, next: &T, high: B| #[trigger] call_requires(check, (candidate, next, high)),
    ensures
        out ==> exists|trail: Seq<(&T, B)>| #[trigger] climbed_suffix(check, rows@, 0, last, initial, trail),
        !out ==> exists|left: int, trail: Seq<(&T, B)>| 0 < left
            && #[trigger] climbed_suffix(check, rows@, left, last, initial, trail)
            && compared_winner(check, &rows@[left - 1], trail.last(), None),
))]
pub(super) fn every_winner<T, B: Copy, F: Fn(&T, &T, B) -> (bool, Option<(bool, B)>)>(
    rows: &[T], last: &T, initial: B, check: F,
) -> bool {
    let mut left = rows.len();
    let mut next = last;
    let mut upper = initial;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut trail = seq![(last, initial)]; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= rows@.len(),
            forall|a: &T, b: &T, high: B| #[trigger] call_requires(check, (a, b, high)),
            climbed_suffix(check, rows@, left as int, last, initial, trail),
            trail.last() == (next, upper),
        decreases left,
    ))]
    while left > 0 {
        let candidate = &rows[left - 1];
        let answer = check(candidate, next, upper);
        #[cfg(verus_keep_ghost)]
        proof! { assert(call_ensures(check, (candidate, trail.last().0, trail.last().1), answer)); }
        match climb(answer.0, answer.1) {
            Climb::Tied => {}
            Climb::Unproved => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(compared_winner(check, candidate, trail.last(), None)); }
                return false;
            }
            Climb::Above(high) => {
                upper = high;
                next = candidate;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = trail;
            assert(compared_winner(check, candidate, before.last(), Some((next, upper))));
            trail = before.push((next, upper));
            assert forall|k: int| 0 <= k < trail.len() - 1 implies
                #[trigger] winner_step(check, rows@, trail, k) by {
                if k < before.len() - 1 {
                    assert(winner_step(check, rows@, before, k));
                } else {
                    assert(trail[k] == before.last());
                    assert(rows@.len() - 1 - k == left - 1);
                    assert(trail[k + 1] == (next, upper));
                }
            }
        }
        left -= 1;
    }
    true
}

/// Try the widest box first and halve the relative tolerance at each step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[0] == 64, out@[6] == 4096,
    forall|i: int| 0 <= i < 6 ==> #[trigger] out@[i] * 2 == out@[i + 1],
))]
pub(super) fn divisors() -> [i128; 7] {
    [64, 128, 256, 512, 1024, 2048, 4096]
}

/// A total with one more signed part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i128::MIN <= total + part <= i128::MAX,
    ensures out == total + part,
))]
fn raised(total: i128, part: i128) -> i128 { total + part }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TextStatistics {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.documents == 0, out.length == 0, out.frequencies@.len() == 0,
    ))]
    fn default() -> Self {
        Self { documents: 0, length: 0, frequencies: Vec::new() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TextStatistics {
    /// Combine signed contributions in query order.
    /// The receiver fixes the term slots and keeps any suffix absent from this part.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            i128::MIN <= old(self).documents + part.documents <= i128::MAX,
            i128::MIN <= old(self).length + part.length <= i128::MAX,
            forall|i: int| 0 <= i < old(self).frequencies@.len() && i < part.frequencies@.len() ==>
                i128::MIN <= old(self).frequencies@[i] + #[trigger] part.frequencies@[i] <= i128::MAX,
        ensures
            final(self).documents == old(self).documents + part.documents,
            final(self).length == old(self).length + part.length,
            final(self).frequencies@.len() == old(self).frequencies@.len(),
            forall|i: int| 0 <= i < old(self).frequencies@.len() ==>
                #[trigger] final(self).frequencies@[i] == old(self).frequencies@[i]
                    + (if i < part.frequencies@.len() { part.frequencies@[i] as int } else { 0int }),
    ))]
    pub fn accumulate(&mut self, part: Self) {
        self.documents = raised(self.documents, part.documents);
        self.length = raised(self.length, part.length);
        let mut at = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.documents == old(self).documents + part.documents,
                self.length == old(self).length + part.length,
                self.frequencies@.len() == old(self).frequencies@.len(),
                at <= self.frequencies@.len(), at <= part.frequencies@.len(),
                forall|i: int| at <= i < self.frequencies@.len() && i < part.frequencies@.len() ==>
                    i128::MIN <= old(self).frequencies@[i] + #[trigger] part.frequencies@[i] <= i128::MAX,
                forall|i: int| 0 <= i < at ==>
                    #[trigger] self.frequencies@[i] == old(self).frequencies@[i] + part.frequencies@[i],
                forall|i: int| at <= i < self.frequencies@.len() ==>
                    #[trigger] self.frequencies@[i] == old(self).frequencies@[i],
            decreases self.frequencies@.len() - at,
        ))]
        while at < self.frequencies.len() && at < part.frequencies.len() {
            let sum = raised(self.frequencies[at], part.frequencies[at]);
            self.frequencies[at] = sum;
            at += 1;
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.documents == 0)))]
    pub(super) fn empty(&self) -> bool { self.documents == 0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.documents > 0)))]
    pub(super) fn inhabited(&self) -> bool { self.documents > 0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.documents == 0 { None } else { Some((self.length, self.documents)) },
    ))]
    pub(super) fn mean(&self) -> Option<(i128, i128)> {
        if self.empty() { None } else { Some((self.length, self.documents)) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.documents > 0 { Some((self.documents, frequency)) } else { None },
    ))]
    pub(super) fn idf_counts(&self, frequency: i128) -> Option<(i128, i128)> {
        if self.inhabited() { Some((self.documents, frequency)) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid(self)))]
    pub(super) fn valid(&self) -> bool {
        valid_counts(self.documents, self.length, &self.frequencies)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (
        valid(now) && now.documents == self.documents && now.length == self.length
        && now.frequencies@.len() == self.frequencies@.len()
        && forall|i: int| 0 <= i < now.frequencies@.len() ==>
            #[trigger] now.frequencies@[i] == self.frequencies@[i]
    )))]
    pub(super) fn exact_center(&self, now: &Self) -> bool {
        if !now.valid() || now.documents != self.documents || now.length != self.length
            || now.frequencies.len() != self.frequencies.len() {
            return false;
        }
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                valid(now), now.documents == self.documents, now.length == self.length,
                at <= now.frequencies@.len(), now.frequencies@.len() == self.frequencies@.len(),
                forall|i: int| 0 <= i < at ==> #[trigger] now.frequencies@[i] == self.frequencies@[i],
            decreases now.frequencies@.len() - at,
        ))]
        while at < now.frequencies.len() {
            if now.frequencies[at] != self.frequencies[at] { return false; }
            at += 1;
        }
        true
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TextBounds {
    /// Use the same limits for the corpus and every term, including an empty vocabulary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.documents.min == limits.0, out.documents.max == limits.1,
        out.length == out.documents,
        out.frequencies@.len() == terms,
        forall|i: int| 0 <= i < terms ==> #[trigger] out.frequencies@[i] == out.documents,
    ))]
    pub(super) fn uniform(terms: usize, limits: (i128, i128)) -> Self {
        let all = CountBand { min: limits.0, max: limits.1 };
        Self { documents: all, length: all, frequencies: vec![all; terms] }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.documents.min < 1 { 1int } else { self.documents.min as int },
        out >= 1,
    ))]
    pub(super) fn least_documents(&self) -> i128 {
        if self.documents.min < 1 { 1 } else { self.documents.min }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == corners((self.length.min, self.length.max),
            (if self.documents.min < 1 { 1i128 } else { self.documents.min }, self.documents.max)),
        out.1.1 >= 1,
    ))]
    pub(super) fn average_corners(&self) -> ((i128, i128), (i128, i128)) {
        ((self.length.min, self.documents.max), (self.length.max, self.least_documents()))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == lowest(self.documents.min, (band.min, band.max)),
    ))]
    pub(super) fn lowest_idf_counts(&self, band: CountBand) -> Option<(i128, i128)> {
        if band.zero_lower_weight() { None } else { Some((self.documents.min, band.max)) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == highest(self.documents.max, (band.min, band.max)),
    ))]
    pub(super) fn highest_idf_counts(&self, band: CountBand) -> (i128, i128) {
        (self.documents.max, band.min)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self.documents.min != 0 && !zero_average),
    ))]
    pub(super) fn scoreable(&self, zero_average: bool) -> bool {
        self.documents.min != 0 && !zero_average
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires divisor > 0,
        ensures
            band_at(out.documents, center.documents as int, divisor as int),
            band_at(out.length, center.length as int, divisor as int),
            out.frequencies@.len() == center.frequencies@.len(),
            forall|i: int| 0 <= i < out.frequencies@.len() ==>
                band_at(#[trigger] out.frequencies@[i], center.frequencies@[i] as int, divisor as int),
    ))]
    pub(super) fn centered_on(center: &TextStatistics, divisor: i128) -> Self {
        let documents = CountBand::around(center.documents, divisor);
        let length = CountBand::around(center.length, divisor);
        let mut frequencies = Vec::with_capacity(center.frequencies.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                divisor > 0,
                frequencies@.len() <= center.frequencies@.len(),
                forall|i: int| 0 <= i < frequencies@.len() ==>
                    band_at(#[trigger] frequencies@[i], center.frequencies@[i] as int, divisor as int),
            decreases center.frequencies@.len() - frequencies@.len(),
        ))]
        while frequencies.len() < center.frequencies.len() {
            let at = frequencies.len();
            frequencies.push(CountBand::around(center.frequencies[at], divisor));
        }
        Self { documents, length, frequencies }
    }

    /// The integer checks of a live witness. The caller also checks the scorer's rounded average.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_bands(self, now, terms)))]
    pub(super) fn admits_counts(&self, now: &TextStatistics, terms: usize) -> bool {
        now.valid() && now.frequencies.len() == terms && self.documents.contains(now.documents)
            && within_bands(&now.frequencies, &self.frequencies)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (in_bands(self, now, terms) && average_inside),
    ))]
    pub(super) fn inside_box(&self, now: &TextStatistics, terms: usize, average_inside: bool) -> bool {
        self.admits_counts(now, terms) && average_inside
    }
}
