//! Stateless read-only cut-bound analytical partitioning (Passive Objects).
//!
//! Each parallel Flight SQL endpoint receives a disjoint [`PartitionSliceSpec`] pinned to the
//! same cut, reader scope, and erasure mask digest. Its scan reads the identities of the slice, so the slices
//! together read each row once.

use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
};
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slice_step;
use slice_step::{contains_id, has_slice, id_slices, inhabited};

/// Statement-level read parameters for admitting a cut-pinned stateless analytical query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnalyticalStatementSettings {
    pub current_time: rtdb_value::instant_text::Instant,
    pub timezone: String,
    pub search_path: Vec<String>,
    pub snapshot_time: Option<rtdb_value::timestamp::Timestamp>,
    pub default_valid_time: Option<rtdb_value::timestamp::Timestamp>,
    pub default_valid_time_range: Option<rtdb_value::time::Interval>,
    pub scan_iid_range: Option<IidRange>,
}

/// Admitted identity, reader scope, and per-page answer release for a pool database opened
/// on a disaggregated stateless analytical reader node.
pub struct StatelessDatabaseGrant {
    pub database_id: rtdb_value::coord::DatabaseId,
    pub reader_scope: rtdb_domain::scope::ScopeFilter,
    pub release: rtdb_trust::release::AnswerRelease,
}

/// Cut-pinned stateless analytical read opened on demand from shared sealed storage without
/// acquiring a writer seat or pre-attaching a writer catalog.
pub struct OpenedStatelessRead {
    pub grant: StatelessDatabaseGrant,
    pub reader: rtdb_adapter_feeds::read_capture::StatelessAnalyticalReader,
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
    /// `DatabaseId`, effective `ScopeFilter`, and a fresh `AnswerRelease`.
    async fn admit_database(
        &self,
        database: &str,
        principal: &rtdb_trust::principal::Principal,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<StatelessDatabaseGrant>;

    /// Authorizes `principal` and opens a cut-pinned [`StatelessAnalyticalReader`] and [`HeldRead`]
    /// for `database` at `cut` (or at the latest coalesced head when `cut` is `None`), optionally
    /// narrowing the admitted `ScopeFilter` to `read_filter` fail-closed before opening storage.
    async fn open_read(
        &self,
        database: &str,
        principal: &rtdb_trust::principal::Principal,
        cut: Option<rtdb_value::coord::Cut>,
        read_filter: Option<&std::collections::BTreeSet<Vec<u8>>>,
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
        if !inhabited(u128::from_be_bytes(start.0), u128::from_be_bytes(end.0)) {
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
        let slice = (u128::from_be_bytes(self.start.0), u128::from_be_bytes(self.end.0));
        contains_id(slice, u128::from_be_bytes(iid.0))
    }

    /// Partitions the entire 128-bit IID space `[Iid::MIN, Iid::MAX]` into `count` exact,
    /// disjoint, contiguous inclusive ranges whose union equals the full keyspace.
    pub fn partition_uniform(count: u32) -> Result<Vec<Self>> {
        if !has_slice(0, count) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition slice count must be at least 1",
            ));
        }
        Ok(id_slices(count).into_iter().map(|(start, end)| Self { start: Iid(start.to_be_bytes()), end: Iid(end.to_be_bytes()) }).collect())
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
        if !has_slice(self.index, self.count) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_OPTIONS,
                "Analytical partition slice index is out of bounds",
            ));
        }
        if let Some(range) = self.iid_range {
            IidRange::new(range.start, range.end)?;
        }
        Ok(())
    }

    /// Generates `count` disjoint partition slices covering the full 128-bit IID space,
    /// each pinned to `erase_mask_digest`.
    pub fn disjoint_slices(count: u32, erase_mask_digest: [u8; 32]) -> Result<Vec<Self>> {
        let ranges = IidRange::partition_uniform(count)?;
        Ok((0..count)
            .zip(ranges)
            .map(|(index, range)| Self {
                index,
                count,
                iid_range: Some(range),
                erase_mask_digest,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn analytical_tickets_keep_every_range_in_order_under_the_same_mask() {
        let mask = std::array::from_fn(|i| i as u8);
        assert!(PartitionSliceSpec::disjoint_slices(0, mask).is_err());
        for count in [1, 3, 7] {
            let tickets = PartitionSliceSpec::disjoint_slices(count, mask).unwrap();
            let ranges = IidRange::partition_uniform(count).unwrap();
            assert_eq!(tickets.len(), count as usize);
            assert_eq!(tickets.len(), ranges.len());
            for ((ticket, range), index) in tickets.into_iter().zip(ranges).zip(0..count) {
                assert_eq!(ticket, PartitionSliceSpec::new(index, count, Some(range), mask).unwrap());
            }
        }
    }

    #[test]
    fn a_single_identity_can_be_the_last_slice_across_a_byte_carry() {
        let before = Iid(255u128.to_be_bytes());
        let id = Iid(256u128.to_be_bytes());
        let last = IidRange::new(id, id).unwrap();
        assert!(last.contains(id));
        assert!(!last.contains(before));
        assert!(!last.contains(Iid(257u128.to_be_bytes())));
        assert!(IidRange::new(before, id).unwrap().contains(id));
        assert!(IidRange::new(id, before).is_err());
        assert!(PartitionSliceSpec::new(u32::MAX - 1, u32::MAX, Some(last), [0; 32]).is_ok());
        assert!(PartitionSliceSpec::new(u32::MAX, u32::MAX, None, [0; 32]).is_err());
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
