//! Physical output selected for a warm page or a cold row group.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_format_keys::table_keys::DataFormat;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A target names the format whose magic the reader will recognize.
// lean-link: data_format = RTDB.Recovery.CanonicalPages.formatOf
pub open spec fn target_format(cold: bool) -> DataFormat {
    if cold { DataFormat::Parquet } else { DataFormat::ArrowIpc }
}
}

/// Workload profile governing cold Parquet Row Group granularity for a table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdTableProfile {
    /// Table declares secondary/accelerated indexes or serves selective point/range historical reads.
    Indexed,
    /// Append-heavy archive or time-series table optimized for analytical columnar scans.
    Archive,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ColdTableProfile {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self is Archive { archive } else { indexed },
    ))]
    pub(super) const fn rows(self, indexed: usize, archive: usize) -> usize {
        match self {
            Self::Indexed => indexed,
            Self::Archive => archive,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if small { 64usize } else { rows },
))]
fn cold_rows(rows: usize, small: bool) -> usize {
    if small { 64 } else { rows }
}

/// Resolved physical output target for a compaction job.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ColdTarget {
    pub format: DataFormat,
    pub row_group_rows: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ColdTarget {
    /// Arrow IPC warm/hot target using `page_size` rows per page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.format == target_format(false),
        out.row_group_rows == page_size,
    ))]
    pub const fn arrow(page_size: usize) -> Self {
        Self {
            format: DataFormat::ArrowIpc,
            row_group_rows: page_size,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.format == target_format(true),
        out.row_group_rows == if small { 64usize } else { profile_rows },
    ))]
    pub(super) fn parquet(profile_rows: usize, small: bool) -> Self {
        Self {
            format: DataFormat::Parquet,
            row_group_rows: cold_rows(profile_rows, small),
        }
    }
}
