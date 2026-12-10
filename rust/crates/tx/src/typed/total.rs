//! A group total over signed ordered projections at a captured cut.

use std::collections::BTreeSet;

use rtdb_fold_core::index::section::{IndexRead, Summary};
use rtdb_format::index_key::KeyRange;
use rtdb_value::error::{Anomaly, Result};

use super::{derive::{entry_row, sliced_entry_key}, filter::ValidSelect, query::Answer};

/// The rows with live entries in the selected groups.
pub fn group_rows(
    read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, arity: usize,
) -> Result<BTreeSet<Vec<u8>>> {
    let window = valid.section_window();
    ranges.iter().flat_map(|range| read.scan_valid(range, window, now)).map(|entry| {
        sliced_entry_key(&entry.key).and_then(|key| entry_row(key, arity)).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_core::errors::CORRUPT_SECTION,
            "A summarized projection has an invalid entry",
        ))
    }).collect()
}

pub fn answer<R>(
    read: &IndexRead<'_>, ranges: &[KeyRange], valid: ValidSelect, now: i64, sums: usize,
) -> Result<Answer<R>> {
    let window = valid.section_window();
    let total = ranges.iter().fold(Summary::zero(sums), |total, range| {
        total.add(&read.summary_slices(range, window, now, sums))
    });
    let count = u64::try_from(total.rows).map_err(|_| Anomaly::from_code(
        rtdb_fold_core::errors::CORRUPT_SECTION,
        "A summarized projection has a negative count",
    ))?;
    Ok(Answer::Total { count, sums: total.sums })
}
