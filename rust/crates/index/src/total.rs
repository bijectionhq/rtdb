//! A group total over signed ordered projections at a captured cut.

#[path = "total_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_step;
use total_step as step;

use rtdb_storage_encoding::exact_sum::coefficient::{self, Coefficient};
use rtdb_storage_encoding::index_key::KeyRange;
use {rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};

use crate::section::{ContributorDigest, IndexRead, ValidSlice, WideSummary};
use serde::{Deserialize, Serialize};

/// A total's evaluation clock. A moving valid instant advances by the same elapsed time as this clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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

/// One owner's wide contribution to a total over `ranges`: counts and signed sums before any overflow policy. Nothing
/// here refuses or clamps, so a partial that passes the i128 boundary is still exact (SHARD-v2 R35).
pub fn partial(read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize) -> WideSummary {
    read.summary_slice_ranges(ranges, window, now, sums)
}

pub fn partial_with_contributors(
    read: &IndexRead<'_>, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize,
) -> (WideSummary, ContributorDigest) {
    ranges.iter().fold((WideSummary::zero(sums), ContributorDigest::default()), |(total, contributors), range| {
        read.add_summary_evidence(range, Some((window, now)), (total, contributors))
    })
}

/// The exact combination of every owner's partial. Addition in wide form is associative and exact, so the order and the
/// grouping of the owners cannot change the total.
pub fn combine<'a>(parts: impl IntoIterator<Item = &'a WideSummary>, sums: usize) -> WideSummary {
    let mut total = WideSummary::zero(sums);
    for part in parts { total += part; }
    total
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
    fn ranges_reuse_one_wide_total_and_add_only_their_admitted_contributors() {
        use crate::{projection::VersionId, section::{EraseMask, Section, Sign, SignedEntry, Summary}};

        let window = ValidSlice { from: -5, to: 5 };
        let row = |id, sign, at, value| {
            let version = VersionId { iid: [id; 16], system_from: 1, version: 1, ordinal: 0 };
            let mut key = vec![id];
            version.encode(&mut key);
            window.append(&mut key);
            SignedEntry {
                key, version, at, time: 1, sign, payload: 9i64.to_be_bytes().to_vec(),
                summary: Summary { rows: 1, length: 4, sums: vec![value] },
            }
        };
        let first = row(1, Sign::Plus, 1, i128::MAX);
        let second = row(2, Sign::Plus, 1, 1);
        let hidden = row(3, Sign::Plus, 1, i128::MIN);
        let mask = EraseMask::new([hidden.version]);
        let sections = [Section::new(vec![first.clone(), second, hidden]), Section::new(vec![row(2, Sign::Minus, 2, 1)])];
        let ranges = [(vec![1], vec![2]), (vec![2], vec![4]), (vec![5], vec![])];
        for cut in [1, 2] {
            let read = IndexRead::new(&sections, cut, &mask);
            for now in [8, 9] {
                let mut held = (WideSummary::zero(2), ContributorDigest::default());
                let buffer = held.0.sums.as_ptr();
                let mut expected = held.clone();
                for range in &ranges {
                    let frame = Some((window, now));
                    let (values, evidence) = read.summary_evidence(range, frame, 2);
                    expected = (expected.0.add(&values), expected.1.combine(evidence));
                    held = read.add_summary_evidence(range, frame, held);
                    assert_eq!(held.0.sums.as_ptr(), buffer);
                    assert_eq!(held, expected);
                }
                assert_eq!(partial_with_contributors(&read, &ranges, window, now, 2), expected);
                assert_eq!(partial(&read, &ranges, window, now, 2), expected.0);
                assert_eq!(partial(&read, &[], window, now, 2), WideSummary::zero(2));
                assert_eq!(held.0.rows, if now == 9 { 0 } else if cut == 1 { 2 } else { 1 });
                if now == 8 && cut == 2 { assert_eq!(held.1, ContributorDigest::signed(&first)); }
            }
        }
    }

    #[test]
    fn owner_partials_extend_to_the_widest_measures_and_keep_narrow_prefixes() {
        let wide = WideSummary { rows: 2, length: 3, sums: vec![max(), coefficient::widen(-7)] };
        let parts = [part(1, max()), wide, part(-1, coefficient::negate(max()))];
        for sums in 0..=3 {
            let mut expected = WideSummary::zero(sums);
            let mut total = expected.clone();
            for part in &parts {
                let old = total.sums.as_ptr();
                let fits = total.sums.len() >= part.sums.len();
                expected = expected.add(part);
                total += part;
                assert_eq!(total, expected);
                if fits { assert_eq!(total.sums.as_ptr(), old); }
            }
            assert_eq!(combine(&parts, sums), expected);
        }
    }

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
