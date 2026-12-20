//! Lossless Parquet event codec, `rtdb-seal` paging, and Row-Group reader/writer.
//!
//! Historical cold `r<date>` runs graduate from Arrow IPC to Apache Parquet behind this boundary
//! so query operators, scan mergers, and the storage sealer remain independent of file format.

pub mod pages;
mod read;
pub(crate) mod schema;
mod write;

#[cfg(test)]
mod tests;

use rtdb_value::error::Anomaly;

pub use pages::{PARQUET_FILE, ParquetFile};
pub use read::{ParquetEventFile, ParquetFileLayout};
pub use write::{
    PaddedRowGroup, ParquetEventWriter, write_parquet_file, write_parquet_pages,
    write_patched_footer_padded, write_redacted_row_group_padded,
};

/// Target Row Group size for indexed warm-cold Parquet runs (selective point/range reads and
/// finer `PageView` erasure patching).
pub const INDEXED_COLD_ROW_GROUP_ROWS: usize = 16_384;

/// Target Row Group size for append-heavy cold archive Parquet runs (higher compression ratio).
pub const ARCHIVE_COLD_ROW_GROUP_ROWS: usize = 65_536;

/// Parquet file-level key-value metadata key carrying the canonical serialized Arrow logical schema
/// (`arrow_schema::Schema` as JSON) for 100% lossless `EventBatch` round-trip.
pub const RTDB_LOGICAL_SCHEMA_META_KEY: &str = "rtdb.logical_schema";

/// Default ZSTD compression level used for cold Parquet runs.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Scoped compression policy for a paused, current-thread simulation runtime.
#[cfg(feature = "sim")]
pub mod simulation {
    use std::cell::Cell;

    use super::DEFAULT_ZSTD_LEVEL;

    thread_local! {
        static LEVEL: Cell<i32> = const { Cell::new(DEFAULT_ZSTD_LEVEL) };
    }

    pub(super) fn level(configured: i32) -> i32 {
        if configured == DEFAULT_ZSTD_LEVEL { LEVEL.get() } else { configured }
    }

    /// Use fast Zstd for default cold writes until this run returns or unwinds.
    pub fn with_fast_zstd<T>(run: impl FnOnce() -> T) -> T {
        struct Restore(i32);
        impl Drop for Restore {
            fn drop(&mut self) {
                LEVEL.set(self.0);
            }
        }
        let _restore = Restore(LEVEL.replace(1));
        run()
    }

    #[test]
    fn fast_zstd_only_overrides_defaults_inside_the_run() {
        with_fast_zstd(|| {
            assert_eq!(level(DEFAULT_ZSTD_LEVEL), 1);
            assert_eq!(level(7), 7);
            with_fast_zstd(|| assert_eq!(level(DEFAULT_ZSTD_LEVEL), 1));
            assert_eq!(level(DEFAULT_ZSTD_LEVEL), 1);
        });
        assert_eq!(level(DEFAULT_ZSTD_LEVEL), DEFAULT_ZSTD_LEVEL);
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
        Self {
            max_row_group_rows: INDEXED_COLD_ROW_GROUP_ROWS,
            zstd_level: DEFAULT_ZSTD_LEVEL,
        }
    }

    /// Options tuned for append-heavy cold archive runs (`65,536` rows/Row Group, ZSTD level 3).
    pub const fn archive_cold() -> Self {
        Self {
            max_row_group_rows: ARCHIVE_COLD_ROW_GROUP_ROWS,
            zstd_level: DEFAULT_ZSTD_LEVEL,
        }
    }
}

impl Default for ParquetWriteOptions {
    fn default() -> Self {
        Self::indexed_cold()
    }
}

pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PARQUET, error.to_string())
}

pub(crate) fn read_error(error: std::io::Error) -> Anomaly {
    match error.downcast::<Anomaly>() {
        Ok(anomaly) => anomaly,
        Err(error) => invalid(error),
    }
}

pub(crate) fn allocation_add(left: usize, right: usize) -> rtdb_value::error::Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| invalid("Parquet allocation exceeds addressable memory"))
}

pub(crate) fn allocation_mul(left: usize, right: usize) -> rtdb_value::error::Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| invalid("Parquet allocation exceeds addressable memory"))
}
