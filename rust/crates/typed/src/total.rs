//! A group total over signed ordered projections at a captured cut.

use std::collections::BTreeSet;

use arrow_buffer::i256;
use crate::index::section::{IndexRead, WideSummary};
use rtdb_value::index_key::KeyRange;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};

use super::{derive::{entry_row, sliced_entry_key}, filter::ValidSelect, query::Answer, submit::Overflow};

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

pub fn answer<R>(
    read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, sums: usize, overflow: Overflow,
) -> Result<Answer<R>> {
    let window = valid.section_window();
    let total = ranges.iter().fold(WideSummary::zero(sums), |total, range| {
        total.add(&read.summary_slices(range, window, now, sums))
    });
    let count = u64::try_from(total.rows).map_err(|_| Anomaly::from_code(
        crate::errors::CORRUPT_SECTION,
        "A summarized projection has a negative count",
    ))?;
    let sums = total.sums.into_iter().map(|sum| {
        match overflow {
            Overflow::Refuse => sum.to_i128().ok_or_else(|| Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code(),
                "A total sum exceeds the signed 128-bit coefficient domain",
            )),
            Overflow::Clamp => Ok(sum.to_i128().unwrap_or(if sum < i256::ZERO { i128::MIN } else { i128::MAX })),
        }
    }).collect::<Result<_>>()?;
    Ok(Answer::Total { count, sums })
}
