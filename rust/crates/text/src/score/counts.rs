//! Signed corpus counts shared by publication and rank stability.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
pub(super) struct CountBand {
    pub(super) min: i128,
    pub(super) max: i128,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn radius(value: int, divisor: int) -> int {
    if value < 0 || value / divisor < 1 { 1 } else { value / divisor }
}
}

impl CountBand {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires divisor > 0,
        ensures ({
            let r = radius(value as int, divisor as int);
            &&& out.min == if value < r { 0int } else { value as int - r }
            &&& out.max == if value as int + r > i128::MAX { i128::MAX as int } else { value as int + r }
        }),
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
