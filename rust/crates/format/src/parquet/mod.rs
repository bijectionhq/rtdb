//! Lossless Parquet event codec, `rtdb-seal` paging, and Row-Group reader/writer.
//!
//! Historical cold `r<date>` runs graduate from Arrow IPC to Apache Parquet behind this boundary
//! so query operators, scan mergers, and the storage sealer remain independent of file format.

#[cfg_attr(not(any(test, feature = "sim")), allow(dead_code, reason = "The scoped encoding policy is only used in simulation."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parquet_step;
mod decimals;
pub mod pages;
mod read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail;
pub(crate) mod schema;
mod write;

#[cfg(test)]
mod tests;

use rtdb_value::error::Anomaly;

pub use pages::{PARQUET_FILE, ParquetFile};
pub use read::{ParquetEventFile, ParquetFileLayout};
pub use write::{
    ParquetEventWriter, write_parquet_file, write_parquet_pages,
};

/// Target Row Group size for indexed warm-cold Parquet runs (selective point/range reads).
pub const INDEXED_COLD_ROW_GROUP_ROWS: usize = parquet_step::row_group_rows(false);

/// Target Row Group size for append-heavy cold archive Parquet runs (higher compression ratio).
pub const ARCHIVE_COLD_ROW_GROUP_ROWS: usize = parquet_step::row_group_rows(true);

/// Parquet file-level key-value metadata key carrying the canonical serialized Arrow logical schema
/// (`arrow_schema::Schema` as JSON) for 100% lossless `EventBatch` round-trip.
pub const RTDB_LOGICAL_SCHEMA_META_KEY: &str = "rtdb.logical_schema";

/// Default ZSTD compression level used for cold Parquet runs.
pub const DEFAULT_ZSTD_LEVEL: i32 = parquet_step::zstd_level(false);

/// Scoped cold writer policy for a paused, current-thread simulation runtime.
#[cfg(any(test, feature = "sim"))]
pub mod simulation {
    use std::cell::Cell;

    use super::{DEFAULT_ZSTD_LEVEL, parquet_step};

    /// The harness identifies the workload before any cold files are written.
    #[derive(Clone, Copy, Debug)]
    pub enum ColdRun {
        BulkChaos(u64),
        Regression,
        CorruptionControl,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Encoding {
        Zstd(i32),
        Plain,
    }

    const PRODUCTION: Encoding = Encoding::Zstd(DEFAULT_ZSTD_LEVEL);

    thread_local! {
        static ENCODING: Cell<Encoding> = const { Cell::new(PRODUCTION) };
    }

    pub(super) fn encoding(configured: i32) -> Encoding {
        if parquet_step::uses_scope(configured) { ENCODING.get() } else { Encoding::Zstd(configured) }
    }

    /// Scope the entire run, including creation of any files used by corruption controls.
    pub fn with_cold_writes<T>(kind: ColdRun, run: impl FnOnce() -> T) -> T {
        let bulk_seed = match kind {
            ColdRun::BulkChaos(seed) => Some(seed),
            ColdRun::Regression | ColdRun::CorruptionControl => None,
        };
        let encoding = if parquet_step::plain_run(bulk_seed) { Encoding::Plain } else { PRODUCTION };
        scoped(encoding, run)
    }

    /// Use level-one Zstd with full dictionaries and statistics for default cold writes.
    pub fn with_fast_zstd<T>(run: impl FnOnce() -> T) -> T {
        scoped(Encoding::Zstd(parquet_step::zstd_level(true)), run)
    }

    fn scoped<T>(encoding: Encoding, run: impl FnOnce() -> T) -> T {
        struct Restore(Encoding);
        impl Drop for Restore {
            fn drop(&mut self) {
                ENCODING.set(self.0);
            }
        }
        let _restore = Restore(ENCODING.replace(encoding));
        run()
    }

    #[test]
    fn every_eighth_bulk_run_uses_the_production_encoding() {
        for seed in [0, 8, 16] {
            with_cold_writes(ColdRun::BulkChaos(seed), || assert_eq!(encoding(DEFAULT_ZSTD_LEVEL), PRODUCTION));
        }
    }

    #[test]
    fn cold_policy_is_scoped_to_default_writes_and_restored_on_unwind() {
        let current = || encoding(DEFAULT_ZSTD_LEVEL);
        with_fast_zstd(|| {
            assert_eq!(current(), Encoding::Zstd(1));
            with_cold_writes(ColdRun::BulkChaos(9), || {
                assert_eq!(current(), Encoding::Plain);
                assert_eq!(encoding(7), Encoding::Zstd(7));
                with_cold_writes(ColdRun::CorruptionControl, || assert_eq!(current(), PRODUCTION));
                assert_eq!(current(), Encoding::Plain);
            });
            assert_eq!(current(), Encoding::Zstd(1));
        });
        let result = std::panic::catch_unwind(|| {
            with_cold_writes(ColdRun::BulkChaos(3), || panic!("interrupted run"));
        });
        assert!(result.is_err());
        assert_eq!(current(), PRODUCTION);
    }
}

pub(crate) const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
pub(crate) const PHYSICAL_OP_FIELD: &str = "_op";
pub(crate) const PHYSICAL_PUT_FIELD: &str = "_put";
pub(crate) const PHYSICAL_TAG_FIELD: &str = "_tag";
pub(crate) const PHYSICAL_EMPTY_STRUCT_FIELD: &str = "_empty";

pub(crate) const OP_DELETE: i8 = 0;
pub(crate) const OP_ERASE: i8 = 1;
pub(crate) const OP_PUT: i8 = 2;
pub(crate) const OP_REDACTED: i8 = 3;

/// Configuration for writing cold Parquet event files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParquetWriteOptions {
    /// Maximum rows per Row Group when using streaming [`ParquetEventWriter::write`].
    /// Explicit [`ParquetEventWriter::write_event_page`] calls flush one Row Group per page
    /// so `PageDirectory` leaf indices stay 1-to-1 with Row Group ordinals.
    pub max_row_group_rows: usize,
    /// ZSTD compression level (`1..=22`).
    pub zstd_level: i32,
}

impl ParquetWriteOptions {
    /// Options tuned for indexed warm-cold tables (`16,384` rows/Row Group, ZSTD level 3).
    pub const fn indexed_cold() -> Self {
        let (max_row_group_rows, zstd_level) = parquet_step::cold_options(false);
        Self { max_row_group_rows, zstd_level }
    }

    /// Options tuned for append-heavy cold archive runs (`65,536` rows/Row Group, ZSTD level 3).
    pub const fn archive_cold() -> Self {
        let (max_row_group_rows, zstd_level) = parquet_step::cold_options(true);
        Self { max_row_group_rows, zstd_level }
    }
}

impl Default for ParquetWriteOptions {
    fn default() -> Self {
        Self::indexed_cold()
    }
}

impl std::fmt::Display for tail::TailFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Magic => "Parquet file has no trailing PAR1 magic",
            Self::Exceeds => "Parquet footer exceeds its file",
            Self::Overlaps => "Parquet footer overlaps the leading PAR1 header",
        })
    }
}

pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PARQUET, error.to_string())
}

/// What a stored file says that does not decode. [`invalid`] is what a writer cannot store.
pub(crate) fn damaged(error: impl std::fmt::Display) -> Anomaly { crate::errors::CORRUPT_PARQUET.because(error) }

pub(crate) fn allocation_add(left: usize, right: usize) -> rtdb_value::error::Result<usize> {
    parquet_step::allocation_add(left, right)
        .ok_or_else(|| invalid("Parquet allocation exceeds addressable memory"))
}

pub(crate) fn allocation_mul(left: usize, right: usize) -> rtdb_value::error::Result<usize> {
    parquet_step::allocation_mul(left, right)
        .ok_or_else(|| invalid("Parquet allocation exceeds addressable memory"))
}
