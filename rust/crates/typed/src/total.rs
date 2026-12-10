//! A group total over signed ordered projections at a captured cut.

use std::collections::BTreeSet;

use arrow_buffer::i256;
use crate::index::section::{IndexRead, WideSummary};
use rtdb_value::index_key::KeyRange;
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, labels::RowAccess, timestamp::Timestamp};

use super::{derive::{entry_row, sliced_entry_key}, filter::ValidSelect, query::Answer, submit::Overflow};

/// The residue admitted by the valid window and the next residue it could admit as the window advances.
#[derive(Default)]
pub struct KeptTotal {
    pub count: u64,
    pub next_admission: Option<Timestamp>,
}

pub fn admits_carry(access: RowAccess<'_>, label_column: Option<&str>, place: &[u8]) -> bool {
    access == RowAccess::All || label_column == Some(crate::model::PLACE) && access.admits(Some(place))
}

pub fn kept_total(carries: impl Iterator<Item = (Timestamp, u64)>, valid_until: Timestamp) -> Result<KeptTotal> {
    let mut total = KeptTotal::default();
    for (at, count) in carries {
        if at < valid_until {
            total.count = add_kept(total.count, count)?;
        } else {
            total.next_admission = total.next_admission.into_iter().chain([at]).min();
        }
    }
    Ok(total)
}

pub(crate) fn add_kept(count: u64, kept: u64) -> Result<u64> {
    count.checked_add(kept).ok_or_else(|| Anomaly::from_code(
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code(), "A kept total exceeds the count domain",
    ))
}

/// The rows with live entries in the selected groups.
pub fn group_rows(
    read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, arity: usize,
) -> Result<BTreeSet<Vec<u8>>> {
    let window = valid.section_window();
    ranges.iter().flat_map(|range| read.scan_valid(range, window, now)).map(|entry| {
        sliced_entry_key(&entry.key).and_then(|key| entry_row(key, arity)).ok_or_else(|| Anomaly::from_code(
            crate::errors::CORRUPT_SECTION,
            "A summarized projection has an invalid entry",
        ))
    }).collect()
}

/// One owner's wide contribution to a total over `ranges`: counts and signed sums before any overflow policy. Nothing
/// here refuses or clamps, so a partial that passes the i128 boundary is still exact (SHARD-v2 R35).
pub fn partial(read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, sums: usize) -> WideSummary {
    let window = valid.section_window();
    ranges.iter().fold(WideSummary::zero(sums), |total, range| {
        total.add(&read.summary_slices(range, window, now, sums))
    })
}

/// The exact combination of every owner's partial. Addition in wide form is associative and exact, so the order and the
/// grouping of the owners cannot change the total.
pub fn combine<'a>(parts: impl IntoIterator<Item = &'a WideSummary>, sums: usize) -> WideSummary {
    parts.into_iter().fold(WideSummary::zero(sums), |total, part| total.add(part))
}

pub fn answer<R>(
    read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, sums: usize, overflow: Overflow,
) -> Result<Answer<R>> {
    finish(partial(read, ranges, valid, now, sums), overflow)
}

/// The answer a combined total gives: the overflow policy is applied here, once, at the signed i128 boundary, and
/// nowhere before it.
pub fn finish<R>(total: WideSummary, overflow: Overflow) -> Result<Answer<R>> {
    let count = u64::try_from(total.rows).map_err(|_| Anomaly::from_code(
        crate::errors::CORRUPT_SECTION,
        "A summarized projection has a negative count",
    ))?;
    let sums = total.sums.into_iter().map(|sum| {
        observed_sum(sum, overflow).ok_or_else(|| Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code(),
                "A total sum exceeds the signed 128-bit coefficient domain",
        ))
    }).collect::<Result<_>>()?;
    Ok(Answer::Total { count, sums })
}

pub(crate) fn observed_sum(sum: i256, overflow: Overflow) -> Option<i128> {
    match overflow {
        Overflow::Refuse => sum.to_i128(),
        Overflow::Clamp => Some(sum.to_i128().unwrap_or(if sum < i256::ZERO { i128::MIN } else { i128::MAX })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(rows: i64, sum: i256) -> WideSummary { WideSummary { rows, length: 0, sums: vec![sum] } }

    fn total(parts: &[WideSummary], overflow: Overflow) -> Result<Answer<()>> { finish(combine(parts, 1), overflow) }

    fn max() -> i256 { i256::from_i128(i128::MAX) }

    #[test]
    fn a_sum_that_overflows_only_in_total_is_refused_once() {
        let parts = [part(1, max()), part(1, i256::from_i128(1))];
        let refused = total(&parts, Overflow::Refuse).unwrap_err();
        assert_eq!(refused.code.name, Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code().name);
    }

    #[test]
    fn a_sum_that_overflows_only_in_total_is_clamped_once() {
        let high = [part(1, max()), part(1, max())];
        assert_eq!(total(&high, Overflow::Clamp).unwrap(), Answer::Total { count: 2, sums: vec![i128::MAX] });
        let low = [part(1, i256::from_i128(i128::MIN)), part(1, i256::from_i128(-1))];
        assert_eq!(total(&low, Overflow::Clamp).unwrap(), Answer::Total { count: 2, sums: vec![i128::MIN] });
    }

    /// One owner's partial passes the boundary and another cancels it: the total is in range, so neither policy acts.
    #[test]
    fn a_partial_beyond_the_boundary_does_not_refuse_or_clamp_a_total_that_fits() {
        let beyond = max() + max();
        let cancel = -(max() + i256::from_i128(5));
        let parts = [part(2, beyond), part(1, cancel)];
        for overflow in [Overflow::Refuse, Overflow::Clamp] {
            assert_eq!(total(&parts, overflow).unwrap(), Answer::Total { count: 3, sums: vec![i128::MAX - 5] });
        }
        assert_eq!(total(&[part(2, beyond)], Overflow::Clamp).unwrap(), Answer::Total { count: 2, sums: vec![i128::MAX] }, "alone it clamps");
    }

    #[test]
    fn the_total_does_not_depend_on_the_order_of_the_owners() {
        let parts = [part(1, max()), part(1, i256::from_i128(7)), part(1, i256::from_i128(-9))];
        let reversed = [parts[2].clone(), parts[1].clone(), parts[0].clone()];
        assert_eq!(total(&parts, Overflow::Refuse).unwrap(), total(&reversed, Overflow::Refuse).unwrap());
    }
}
