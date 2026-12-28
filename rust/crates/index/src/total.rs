//! A group total over signed ordered projections at a captured cut.

#[path = "total_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_step;
use total_step as step;

use std::collections::BTreeSet;

use rtdb_storage_encoding::exact_sum::coefficient::{self, Coefficient};
use rtdb_storage_encoding::index_key::KeyRange;
use {rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};

use crate::derive::{entry_row, sliced_entry_key};
use crate::section::{ContributorDigest, IndexRead, ValidSlice, WideSummary};
use serde::{Deserialize, Serialize};

/// A total's evaluation clock. A moving valid instant advances by the same elapsed time as this clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalFrame {
    pub live_at: Timestamp,
    pub moving_valid_time: bool,
}

/// The policy for a bounded add or total whose sum is outside its result domain.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Overflow {
    /// Refuse the operation.
    #[default]
    Refuse,
    /// Return or apply the nearest allowed value.
    Clamp,
}

/// The result after combining every partial and applying the overflow policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Total {
    pub count: u64,
    pub sums: Vec<i128>,
}

/// The residue admitted by the valid window and the next residue it could admit as the window advances.
#[derive(Default)]
pub struct KeptTotal {
    pub count: u64,
    pub next_admission: Option<Timestamp>,
}

pub fn admits_carry(access: RowAccess, place_is_label: bool, place: &[u8]) -> bool {
    let all = access == RowAccess::All;
    let admitted = step::needs_label(all, place_is_label) && access.is_allowed();
    step::carry_allowed(all, admitted)
}

pub fn kept_total(carries: impl Iterator<Item = (Timestamp, u64)>, valid_until: Timestamp) -> Result<KeptTotal> {
    let mut total = KeptTotal::default();
    for (at, count) in carries {
        if step::in_window(at.0, valid_until.0) {
            total.count = add_kept(total.count, count)?;
        } else {
            total.next_admission = Some(Timestamp(step::first_pending(total.next_admission.map(|t| t.0), at.0)));
        }
    }
    Ok(total)
}

pub fn add_kept(count: u64, kept: u64) -> Result<u64> {
    step::add_count(count, kept).ok_or_else(|| Anomaly::from_code(
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code(), "A kept total exceeds the count domain",
    ))
}

/// The rows with live entries in the selected groups.
pub fn group_rows(
    read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, arity: usize,
) -> Result<BTreeSet<Vec<u8>>> {
    ranges.iter().flat_map(|range| read.scan_valid(range, window, now)).map(|entry| {
        sliced_entry_key(&entry.key).and_then(|key| entry_row(key, arity)).ok_or_else(|| Anomaly::from_code(
            crate::errors::CORRUPT_SECTION,
            "A summarized projection has an invalid entry",
        ))
    }).collect()
}

/// One owner's wide contribution to a total over `ranges`: counts and signed sums before any overflow policy. Nothing
/// here refuses or clamps, so a partial that passes the i128 boundary is still exact (SHARD-v2 R35).
pub fn partial(read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize) -> WideSummary {
    partial_with_contributors(read, ranges, window, now, sums).0
}

pub fn partial_with_contributors(
    read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize,
) -> (WideSummary, ContributorDigest) {
    ranges.iter().fold((WideSummary::zero(sums), ContributorDigest::default()), |(total, contributors), range| {
        let (values, selected) = read.summary_evidence(range, Some((window, now)), sums);
        (total.add(&values), contributors.combine(selected))
    })
}

/// The exact combination of every owner's partial. Addition in wide form is associative and exact, so the order and the
/// grouping of the owners cannot change the total.
pub fn combine<'a>(parts: impl IntoIterator<Item = &'a WideSummary>, sums: usize) -> WideSummary {
    parts.into_iter().fold(WideSummary::zero(sums), |total, part| total.add(part))
}

pub fn answer(
    read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize, overflow: Overflow,
) -> Result<Total> {
    finish(partial(read, ranges, window, now, sums), overflow)
}

/// The answer a combined total gives: the overflow policy is applied here, once, at the signed i128 boundary, and
/// nowhere before it.
pub fn finish(total: WideSummary, overflow: Overflow) -> Result<Total> {
    let count = step::row_count(total.rows).ok_or_else(|| Anomaly::from_code(
        crate::errors::CORRUPT_SECTION,
        "A summarized projection has a count outside the unsigned 64-bit domain",
    ))?;
    let sums = total.sums.into_iter().map(|sum| {
        observed_sum(sum, overflow).ok_or_else(|| Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code(),
                "A total sum exceeds the signed 128-bit coefficient domain",
        ))
    }).collect::<Result<_>>()?;
    Ok(Total { count, sums })
}

pub fn observed_sum(sum: Coefficient, overflow: Overflow) -> Option<i128> {
    step::observe(coefficient::narrow(sum), matches!(overflow, Overflow::Clamp), coefficient::negative(sum))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(rows: i128, sum: Coefficient) -> WideSummary { WideSummary { rows, length: 0, sums: vec![sum] } }

    fn total(parts: &[WideSummary], overflow: Overflow) -> Result<Total> { finish(combine(parts, 1), overflow) }

    fn max() -> Coefficient { coefficient::widen(i128::MAX) }

    #[test]
    fn a_total_keeps_the_unsigned_row_count_domain() {
        let rows = i128::from(i64::MAX);
        let parts = [part(rows, Coefficient::default()), part(rows, Coefficient::default()), part(1, Coefficient::default())];
        assert_eq!(total(&parts, Overflow::Refuse).unwrap().count, u64::MAX);
        assert!(finish(combine(&parts, 1).add(&part(1, Coefficient::default())), Overflow::Refuse).is_err());
    }

    #[test]
    fn a_sum_that_overflows_only_in_total_is_refused_once() {
        let parts = [part(1, max()), part(1, coefficient::widen(1))];
        let refused = total(&parts, Overflow::Refuse).unwrap_err();
        assert_eq!(refused.code.name, Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code().name);
    }

    #[test]
    fn a_sum_that_overflows_only_in_total_is_clamped_once() {
        let high = [part(1, max()), part(1, max())];
        assert_eq!(total(&high, Overflow::Clamp).unwrap(), Total { count: 2, sums: vec![i128::MAX] });
        let low = [part(1, coefficient::widen(i128::MIN)), part(1, coefficient::widen(-1))];
        assert_eq!(total(&low, Overflow::Clamp).unwrap(), Total { count: 2, sums: vec![i128::MIN] });
    }

    /// One owner's partial passes the boundary and another cancels it: the total is in range, so neither policy acts.
    #[test]
    fn a_partial_beyond_the_boundary_does_not_refuse_or_clamp_a_total_that_fits() {
        let beyond = coefficient::add(max(), max());
        let cancel = coefficient::negate(coefficient::add(max(), coefficient::widen(5)));
        let parts = [part(2, beyond), part(1, cancel)];
        for overflow in [Overflow::Refuse, Overflow::Clamp] {
            assert_eq!(total(&parts, overflow).unwrap(), Total { count: 3, sums: vec![i128::MAX - 5] });
        }
        assert_eq!(total(&[part(2, beyond)], Overflow::Clamp).unwrap(), Total { count: 2, sums: vec![i128::MAX] }, "alone it clamps");
    }

    #[test]
    fn the_total_does_not_depend_on_the_order_of_the_owners() {
        let parts = [part(1, max()), part(1, coefficient::widen(7)), part(1, coefficient::widen(-9))];
        let reversed = [parts[2].clone(), parts[1].clone(), parts[0].clone()];
        assert_eq!(total(&parts, Overflow::Refuse).unwrap(), total(&reversed, Overflow::Refuse).unwrap());
    }
}
