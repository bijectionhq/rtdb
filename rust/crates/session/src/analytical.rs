//! Stateless read-only cut-bound analytical partitioning and cursor slicing (Passive Objects).
//!
//! Each parallel Flight SQL endpoint receives a disjoint [`PartitionSliceSpec`] pinned to the
//! same cut, IFC reader scope, and erasure mask digest. [`SlicedResultCursor`] enforces the
//! erasure mask digest before releasing every batch and applies the exact partition slice filter
//! under an isolated analytical [`MemoryBudget`].

use std::future::Future;
use std::sync::Arc;

use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_schema::DataType;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{FundedBatch, Selection};
use rtdb_database::delivery::DeliveryGrant;
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
};
use serde::{Deserialize, Serialize};

use crate::{ResultCursor, Schema, StatementRead};

/// Statement-level read parameters for admitting a cut-pinned stateless analytical query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnalyticalStatementSettings {
    pub current_time: rtdb_value::instant_text::Instant,
    pub timezone: String,
    pub snapshot_time: Option<rtdb_value::timestamp::Timestamp>,
    pub default_valid_time: Option<rtdb_value::timestamp::Timestamp>,
    pub default_valid_time_range: Option<rtdb_value::time::Interval>,
    pub scan_iid_range: Option<IidRange>,
}

/// Admitted identity, IFC reader scope, and per-page answer release for a pool database opened
/// on a disaggregated stateless analytical reader node.
pub struct StatelessDatabaseGrant {
    pub database_id: rtdb_value::coord::DatabaseId,
    pub reader_scope: rtdb_value::labels::ReaderScope,
    pub release: rtdb_auth::AnswerRelease,
}

/// Cut-pinned stateless analytical read opened on demand from shared sealed storage without
/// acquiring a writer seat or pre-attaching a writer catalog.
pub struct OpenedStatelessRead {
    pub grant: StatelessDatabaseGrant,
    pub reader: rtdb_database::read_capture::StatelessAnalyticalReader,
    pub read: rtdb_database::held_read::HeldRead,
    /// Judges every delivery of the statement against the erases that followed the capture.
    pub delivery: std::sync::Arc<crate::serving::ViewedQueryDelivery>,
    /// The permit of the cut view the read was opened from (`CutView` CV4). Whoever delivers the statement holds it
    /// until the statement's last batch, so Flight reads count against the reader's bound of open views.
    pub view: Box<dyn Send + Sync>,
}

/// Narrow Passive Object port allowing a `StatelessAnalytical` node to authorize and open any
/// pool database on demand directly from shared sealed object storage.
#[async_trait::async_trait]
pub trait StatelessAnalyticalPort: std::fmt::Debug + Send + Sync {
    /// Authorizes `principal` to read `database` in this pool, returning its current birth
    /// `DatabaseId`, effective IFC `ReaderScope`, and a fresh `AnswerRelease`.
    async fn admit_database(
        &self,
        database: &str,
        principal: &rtdb_auth::Principal,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<StatelessDatabaseGrant>;

    /// Authorizes `principal` and opens a cut-pinned [`StatelessAnalyticalReader`] and [`HeldRead`]
    /// for `database` at `cut` (or at the latest coalesced head when `cut` is `None`), optionally
    /// narrowing the admitted IFC `ReaderScope` to `member_scope` fail-closed before opening storage.
    async fn open_read(
        &self,
        database: &str,
        principal: &rtdb_auth::Principal,
        cut: Option<rtdb_value::coord::Cut>,
        member_scope: Option<&std::collections::BTreeSet<Vec<u8>>>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<OpenedStatelessRead>;
}

/// Inclusive 128-bit IID range `[start, end]` assigned to one parallel analytical reader slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IidRange {
    pub start: Iid,
    pub end: Iid,
}

impl IidRange {
    /// Constructs a validated inclusive IID range, refusing inverted bounds (`start > end`).
    pub fn new(start: Iid, end: Iid) -> Result<Self> {
        if start > end {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition IID range start exceeds end",
            ));
        }
        Ok(Self { start, end })
    }

    /// The full 128-bit IID space `[0x00..00, 0xff..ff]`.
    pub const fn full() -> Self {
        Self {
            start: Iid::MIN,
            end: Iid::MAX,
        }
    }

    /// Whether `iid` falls within this inclusive range `[start, end]`.
    pub fn contains(&self, iid: Iid) -> bool {
        self.start <= iid && iid <= self.end
    }

    /// Partitions the entire 128-bit IID space `[Iid::MIN, Iid::MAX]` into `count` exact,
    /// disjoint, contiguous inclusive ranges whose union equals the full keyspace.
    pub fn partition_uniform(count: u32) -> Result<Vec<Self>> {
        if count == 0 {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition slice count must be at least 1",
            ));
        }
        if count == 1 {
            return Ok(vec![Self::full()]);
        }
        let c = u128::from(count);
        // 2^128 = c * q + extra, where 1 <= extra <= c.
        // The first `extra` slices span `q + 1` values (end = start + q);
        // the remaining `c - extra` slices span `q` values (end = start + q - 1).
        let q = u128::MAX / c;
        let extra = (u128::MAX % c) + 1;
        let mut ranges = Vec::with_capacity(count as usize);
        let mut start: u128 = 0;
        for index in 0..c {
            let span_minus_one = if index < extra { q } else { q - 1 };
            let end = start + span_minus_one;
            ranges.push(Self {
                start: Iid(start.to_be_bytes()),
                end: Iid(end.to_be_bytes()),
            });
            if index + 1 < c {
                start = end + 1;
            }
        }
        Ok(ranges)
    }
}

/// Disjoint partition slice bound inside an authenticated Flight SQL analytical ticket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSliceSpec {
    pub index: u32,
    pub count: u32,
    pub iid_range: Option<IidRange>,
    pub erase_mask_digest: [u8; 32],
}

impl PartitionSliceSpec {
    /// Builds a validated partition slice, rejecting zero count, out-of-bounds index, or inverted IID bounds.
    pub fn new(index: u32, count: u32, iid_range: Option<IidRange>, erase_mask_digest: [u8; 32]) -> Result<Self> {
        let slice = Self {
            index,
            count,
            iid_range,
            erase_mask_digest,
        };
        slice.validate()?;
        Ok(slice)
    }

    /// Validates slice bounds (`count >= 1`, `index < count`, and `start <= end` when `iid_range` is set).
    pub fn validate(&self) -> Result<()> {
        if self.count == 0 || self.index >= self.count {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition slice index is out of bounds",
            ));
        }
        if let Some(range) = self.iid_range
            && range.start > range.end
        {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition IID range start exceeds end",
            ));
        }
        Ok(())
    }

    /// Generates `count` disjoint partition slices covering the full 128-bit IID space,
    /// each pinned to `erase_mask_digest`.
    pub fn disjoint_slices(count: u32, erase_mask_digest: [u8; 32]) -> Result<Vec<Self>> {
        let ranges = IidRange::partition_uniform(count)?;
        Ok(ranges
            .into_iter()
            .enumerate()
            .map(|(index, range)| Self {
                index: index as u32,
                count,
                iid_range: Some(range),
                erase_mask_digest,
            })
            .collect())
    }

    /// Whether an entity with physical `iid` belongs to this slice.
    pub fn matches_iid(&self, iid: Iid) -> bool {
        match self.iid_range {
            Some(range) => range.contains(iid),
            None => self.count > 0 && (u128::from_be_bytes(iid.0) % u128::from(self.count)) == u128::from(self.index),
        }
    }

    /// Filters `batch` to the rows owned by this partition slice under `memory`.
    ///
    /// When `iid_range` is present and `batch` exposes a 16-byte `_iid` column, rows are routed
    /// by `iid_range.contains(iid)`. Otherwise rows are partitioned deterministically by
    /// `(row_offset + row) % count == index`, so the union across slices `0..count` always
    /// equals the exact full query result with zero duplicates and zero dropped rows.
    pub fn filter_batch(
        &self,
        batch: &FundedBatch,
        row_offset: usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        self.validate()?;
        let num_rows = batch.num_rows();
        if num_rows == 0 || (self.count == 1 && self.iid_range.is_none()) {
            return Ok(batch.clone());
        }
        let record = batch.as_record_batch();
        let iid_column = self.iid_range.and_then(|range| {
            let idx = record.schema_ref().index_of("_iid").ok()?;
            if *record.schema_ref().field(idx).data_type() != DataType::FixedSizeBinary(16) {
                return None;
            }
            record
                .column(idx)
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .map(|array| (array, range))
        });

        let count = self.count as usize;
        let target = self.index as usize;
        let mut indices = Vec::new();
        for row in 0..num_rows {
            let selected = match iid_column {
                Some((array, range)) if !array.is_null(row) => {
                    let bytes: [u8; 16] = array.value(row).try_into().map_err(|_| {
                        Anomaly::from_code(crate::errors::PROTOCOL_VIOLATION, "Invalid 16-byte _iid cell")
                    })?;
                    range.contains(Iid(bytes))
                }
                _ => (row_offset.saturating_add(row)) % count == target,
            };
            if selected {
                let row_u32 = u32::try_from(row).map_err(|_| {
                    Anomaly::from_code(crate::errors::PROTOCOL_VIOLATION, "Batch row index exceeds u32")
                })?;
                indices.push(row_u32);
            }
        }
        if indices.len() == num_rows {
            return Ok(batch.clone());
        }
        if indices.is_empty() {
            return batch.select(&Selection::Range { offset: 0, length: 0 }, memory);
        }
        batch.select(&Selection::Indices(indices), memory)
    }

    /// Defensive filter for batches whose base-table scan was ALREADY confined to `self.iid_range`
    /// in `rtdb-query` (`PartitionRead.confined`).
    ///
    /// When `self.iid_range` is set and `batch` exposes a 16-byte `_iid` column, verifies that
    /// every row falls inside `iid_range`. When `_iid` is absent from the projected output schema,
    /// returns `batch` intact without applying modulo-row dropping (which would discard already
    /// partitioned rows).
    pub fn filter_confined_batch(
        &self,
        batch: &FundedBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        self.validate()?;
        let num_rows = batch.num_rows();
        let Some(range) = self.iid_range else {
            return Ok(batch.clone());
        };
        if num_rows == 0 {
            return Ok(batch.clone());
        }
        let record = batch.as_record_batch();
        let Some(array) = record.schema_ref().index_of("_iid").ok().and_then(|idx| {
            (*record.schema_ref().field(idx).data_type() == DataType::FixedSizeBinary(16))
                .then(|| record.column(idx).as_any().downcast_ref::<FixedSizeBinaryArray>())
                .flatten()
        }) else {
            return Ok(batch.clone());
        };
        let mut indices = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            let keep = if array.is_null(row) {
                true
            } else {
                let bytes: [u8; 16] = array.value(row).try_into().map_err(|_| {
                    Anomaly::from_code(crate::errors::PROTOCOL_VIOLATION, "Invalid 16-byte _iid cell")
                })?;
                range.contains(Iid(bytes))
            };
            if keep {
                let row_u32 = u32::try_from(row).map_err(|_| {
                    Anomaly::from_code(crate::errors::PROTOCOL_VIOLATION, "Batch row index exceeds u32")
                })?;
                indices.push(row_u32);
            }
        }
        if indices.len() == num_rows {
            return Ok(batch.clone());
        }
        if indices.is_empty() {
            return batch.select(&Selection::Range { offset: 0, length: 0 }, memory);
        }
        batch.select(&Selection::Indices(indices), memory)
    }
}

/// Passive analytical result cursor enforcing a [`PartitionSliceSpec`] and live erasure digest
/// before releasing each batch under an isolated analytical [`MemoryBudget`].
pub struct SlicedResultCursor {
    cursor: ResultCursor,
    database: String,
    slice: PartitionSliceSpec,
    memory: Arc<MemoryBudget>,
    row_offset: usize,
}

impl SlicedResultCursor {
    /// Wraps `cursor` in a validated partition slice, verifying the pinned erasure mask immediately.
    pub fn new(
        cursor: ResultCursor,
        database: impl Into<String>,
        slice: PartitionSliceSpec,
        memory: Arc<MemoryBudget>,
    ) -> Result<Self> {
        let database = database.into();
        slice.validate()?;
        cursor.statement_read().require_erasure_digest(&database, slice.erase_mask_digest)?;
        Ok(Self {
            cursor,
            database,
            slice,
            memory,
            row_offset: 0,
        })
    }

    pub fn schema(&self) -> &Schema {
        self.cursor.schema()
    }

    pub fn statement_read(&self) -> StatementRead {
        self.cursor.statement_read()
    }

    pub fn slice(&self) -> PartitionSliceSpec {
        self.slice
    }

    pub fn delivery_grant(&self) -> impl Future<Output = Result<DeliveryGrant>> + Send + use<> {
        self.cursor.delivery_grant()
    }

    pub fn record_consumer_error(&self) {
        self.cursor.record_consumer_error();
    }

    pub fn cancel(&mut self) {
        self.cursor.cancel();
    }

    /// Pulls the next non-empty sliced batch after re-verifying the erasure mask digest.
    pub async fn next_batch(&mut self) -> Result<Option<FundedBatch>> {
        loop {
            self.cursor
                .statement_read()
                .require_erasure_digest(&self.database, self.slice.erase_mask_digest)?;
            let Some(batch) = self.cursor.next_batch().await? else {
                return Ok(None);
            };
            let rows = batch.num_rows();
            let filtered = self.slice.filter_batch(&batch, self.row_offset, &self.memory)?;
            self.row_offset = self.row_offset.saturating_add(rows);
            if filtered.num_rows() > 0 {
                return Ok(Some(filtered));
            }
        }
    }

    /// Pulls and encodes the next non-empty sliced batch.
    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&FundedBatch) -> T) -> Result<Option<T>> {
        let Some(batch) = self.next_batch().await? else {
            return Ok(None);
        };
        Ok(Some(encode(&batch)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, builder::FixedSizeBinaryBuilder};
    use arrow_schema::{Field, Schema as ArrowSchema};

    #[test]
    fn iid_range_uniform_partition_is_disjoint_and_covers_entire_128_bit_space() {
        assert!(IidRange::partition_uniform(0).is_err());
        assert!(IidRange::new(Iid([0x10; 16]), Iid([0x0f; 16])).is_err());

        for count in [1u32, 2, 3, 4, 5, 7, 16] {
            let ranges = IidRange::partition_uniform(count).unwrap();
            assert_eq!(ranges.len(), count as usize);
            assert_eq!(ranges.first().unwrap().start, Iid::MIN);
            assert_eq!(ranges.last().unwrap().end, Iid::MAX);

            for pair in ranges.windows(2) {
                let left_end = u128::from_be_bytes(pair[0].end.0);
                let right_start = u128::from_be_bytes(pair[1].start.0);
                assert_eq!(left_end + 1, right_start, "slices must be contiguous and disjoint");
                assert!(pair[0].start <= pair[0].end);
                assert!(pair[1].start <= pair[1].end);
            }

            // Every sample IID matches exactly one slice.
            for sample in [
                Iid::MIN,
                Iid::MAX,
                Iid([0x00, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
                Iid([0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
                Iid([0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
                Iid([0xab; 16]),
            ] {
                let hits = ranges.iter().filter(|range| range.contains(sample)).count();
                assert_eq!(hits, 1, "each IID must fall in exactly one slice for count={count}");
            }
        }
    }

    #[test]
    fn partition_slice_filter_batch_union_equals_full_result_for_iid_and_projected_batches() {
        let memory = MemoryBudget::new(4 << 20);
        let erase = [0x42u8; 32];

        // 1. Batch with explicit 16-byte `_iid` column routed by disjoint `IidRange`s.
        let mut iid_builder = FixedSizeBinaryBuilder::new(16);
        let values: Vec<i64> = (0..12).collect();
        for &v in &values {
            let mut bytes = [0u8; 16];
            bytes[0] = ((v as u8).wrapping_mul(23)) ^ 0x5a;
            bytes[15] = v as u8;
            iid_builder.append_value(bytes).unwrap();
        }
        let iid_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("_iid", DataType::FixedSizeBinary(16), false),
            Field::new("val", DataType::Int64, false),
        ]));
        let iid_batch = RecordBatch::try_new(
            iid_schema,
            vec![
                Arc::new(iid_builder.finish()) as ArrayRef,
                Arc::new(Int64Array::from(values.clone())) as ArrayRef,
            ],
        )
        .unwrap();
        let funded_iid = FundedBatch::admit_raw(iid_batch, &memory).unwrap();

        let slices = PartitionSliceSpec::disjoint_slices(4, erase).unwrap();
        let mut collected = Vec::new();
        for slice in &slices {
            let part = slice.filter_batch(&funded_iid, 0, &memory).unwrap();
            let col = part
                .as_record_batch()
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..col.len() {
                collected.push(col.value(i));
            }
        }
        collected.sort_unstable();
        assert_eq!(collected, values);

        // 2. Projected batch without `_iid` column routed deterministically across slices.
        let proj_batch = RecordBatch::try_from_iter([(
            "val",
            Arc::new(Int64Array::from(values.clone())) as ArrayRef,
        )])
        .unwrap();
        let funded_proj = FundedBatch::admit_raw(proj_batch, &memory).unwrap();
        let mut proj_collected = Vec::new();
        for slice in &slices {
            let part = slice.filter_batch(&funded_proj, 0, &memory).unwrap();
            let col = part
                .as_record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..col.len() {
                proj_collected.push(col.value(i));
            }
        }
        proj_collected.sort_unstable();
        assert_eq!(proj_collected, values);
    }

    #[test]
    fn partition_slice_filter_confined_batch_preserves_projected_rows_and_checks_iid_when_present() {
        let memory = MemoryBudget::new(4 << 20);
        let erase = [0x99u8; 32];
        let slices = PartitionSliceSpec::disjoint_slices(4, erase).unwrap();

        // Projected batch without `_iid` passes through intact (scan already confined to iid_range).
        let vals: Vec<i64> = (10..15).collect();
        let proj = RecordBatch::try_from_iter([(
            "val",
            Arc::new(Int64Array::from(vals.clone())) as ArrayRef,
        )])
        .unwrap();
        let funded_proj = FundedBatch::admit_raw(proj, &memory).unwrap();
        let kept = slices[1].filter_confined_batch(&funded_proj, &memory).unwrap();
        assert_eq!(kept.num_rows(), vals.len());

        // Batch carrying `_iid` still defensively filters any out-of-range row.
        let mut iid_builder = FixedSizeBinaryBuilder::new(16);
        iid_builder.append_value(slices[0].iid_range.unwrap().start.0).unwrap();
        iid_builder.append_value(slices[1].iid_range.unwrap().start.0).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("_iid", DataType::FixedSizeBinary(16), false),
            Field::new("val", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(iid_builder.finish()) as ArrayRef,
                Arc::new(Int64Array::from(vec![100i64, 200i64])) as ArrayRef,
            ],
        )
        .unwrap();
        let funded = FundedBatch::admit_raw(batch, &memory).unwrap();
        let slice1 = slices[1].filter_confined_batch(&funded, &memory).unwrap();
        assert_eq!(slice1.num_rows(), 1);
        let col = slice1.as_record_batch().column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col.value(0), 200);
    }

    #[test]
    fn partition_slice_rejects_out_of_bounds_or_zero_count() {
        let erase = [1u8; 32];
        assert!(PartitionSliceSpec::new(0, 0, None, erase).is_err());
        assert!(PartitionSliceSpec::new(3, 3, None, erase).is_err());
        assert!(PartitionSliceSpec::new(4, 3, None, erase).is_err());
        assert!(PartitionSliceSpec::new(
            0,
            2,
            Some(IidRange { start: Iid([2; 16]), end: Iid([1; 16]) }),
            erase,
        )
        .is_err());
    }
}
