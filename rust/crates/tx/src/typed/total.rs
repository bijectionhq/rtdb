//! A group total over signed ordered projections at a captured cut.

use rtdb_fold_core::index::section::{IndexRead, Summary};
use rtdb_format::index_key::KeyRange;
use rtdb_value::error::{Anomaly, Result};

use super::{filter::ValidSelect, query::Answer};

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
