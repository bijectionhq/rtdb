//! RTDBAF01 for native and embedded readers.
//! Only the directory separates data from padding. Field bytes are opaque
//! here, including trailing zeros. The enclosing read supplies authority.
//! Little-endian header (magic, version, count), then four u32 offsets per
//! row (key start, key end, value end, label end). Each following field
//! starts at the next 8-byte boundary. The last field is one u64 epoch.
#[path = "aligned_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aligned_step;
#[path = "aligned_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aligned_w35_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout;
pub use layout::FrameError;
use layout::{ENTRY, HEADER, aligned, payload};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const MAGIC: &[u8; 8] = b"RTDBAF01";

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid aligned frame ({self:?})")
    }
}

impl std::error::Error for FrameError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AlignedRowView<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub label: &'a [u8],
    pub epoch: &'a [u8; 8],
}

#[derive(Clone, Copy, Debug)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct AlignedFrameRef<'a> {
    bytes: &'a [u8],
    count: usize,
}

impl<'a> AlignedFrameRef<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, FrameError> {
        let count = layout::header_count(bytes, bytes.as_ptr().align_offset(8), bytes.first_chunk::<8>() == Some(MAGIC))?;
        layout::check_directory(bytes, count)?;
        Ok(Self { bytes, count })
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<'a> AlignedFrameRef<'a> {
        pub closed spec fn frame(self) -> (Seq<u8>, usize) { (self.bytes@, self.count) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> AlignedFrameRef<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.frame().0))]
    pub fn as_bytes(self) -> &'a [u8] {
        self.bytes
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.frame().1))]
    pub fn len(self) -> usize {
        self.count
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.frame().1 == 0)))]
    pub fn is_empty(self) -> bool {
        self.count == 0
    }
}

impl<'a> AlignedFrameRef<'a> {
    pub fn row(self, index: usize) -> Option<AlignedRowView<'a>> {
        let [key, value, label, epoch] = layout::borrow_row(self.bytes, self.count, index)?;
        Some(AlignedRowView { key, value, label, epoch: epoch.try_into().ok()? })
    }

    #[allow(clippy::expect_used, reason = "`parse` and `try_build` checked every entry of the directory.")]
    pub fn rows(self) -> impl ExactSizeIterator<Item = AlignedRowView<'a>> {
        (0..self.count).map(move |i| self.row(i).expect("validated directory"))
    }
}

pub struct FrameRow<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub label: &'a [u8],
    pub epoch: u64,
}

#[derive(Default)]
pub struct AlignedFrameBuilder {
    storage: Vec<u8>,
    start: usize,
}

impl AlignedFrameBuilder {
    // Reserve alignment slack even when a growth relocates the allocation.
    fn reserve(&mut self, size: usize) -> Result<(), FrameError> {
        let needed = layout::capacity(size).ok_or(FrameError::Bounds)?;
        if let Some(extra) = aligned_step::growth(needed, self.storage.capacity(), self.storage.len()) {
            self.storage
                .try_reserve(extra)
                .map_err(|_| FrameError::Capacity)?;
            let start = self.storage.as_ptr().align_offset(8);
            let held = self.storage.len();
            let moved = aligned_w35_step::relocation(held, self.start, start).ok_or(FrameError::Capacity)?;
            self.storage.resize(moved.grown, 0);
            self.storage.copy_within(self.start..held, start);
            self.storage.truncate(moved.end);
            self.start = start;
        }
        Ok(())
    }

    fn write_entry(&mut self, written: usize, offsets: [u32; 4]) -> Result<(), FrameError> {
        let (at, end) = aligned_step::entry_span(written, HEADER, ENTRY).ok_or(FrameError::Bounds)?;
        let frame = self.storage.get_mut(self.start..).ok_or(FrameError::Bounds)?;
        let entry = frame.get_mut(at..end).ok_or(FrameError::Bounds)?;
        for (slot, offset) in entry.chunks_exact_mut(4).zip(offsets) {
            slot.copy_from_slice(&offset.to_le_bytes());
        }
        Ok(())
    }

    pub fn build<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = FrameRow<'a>>,
    ) -> Result<AlignedFrameRef<'_>, FrameError> {
        self.try_build(rows.map(Ok))
    }

    pub fn try_build<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = Result<FrameRow<'a>, FrameError>>,
    ) -> Result<AlignedFrameRef<'_>, FrameError> {
        let count = rows.len();
        let mut cursor = payload(count).ok_or(FrameError::Bounds)?;
        self.storage.truncate(self.start);
        self.reserve(cursor)?;
        self.storage.extend_from_slice(MAGIC);
        self.storage.extend_from_slice(&1u32.to_le_bytes());
        self.storage.extend_from_slice(&aligned_w35_step::wire_offset(count).ok_or(FrameError::Bounds)?.to_le_bytes());
        self.storage.resize(self.start + cursor, 0);
        let mut written = 0;
        for row in rows {
            let row = row?;
            if !aligned_step::has_entry(written, count) {
                return Err(FrameError::Directory);
            }
            let mut offsets = [aligned_w35_step::wire_offset(cursor).ok_or(FrameError::Bounds)?; 4];
            for (offset, field) in offsets.iter_mut().skip(1).zip([row.key, row.value, row.label]) {
                let end = aligned_step::field_limit(cursor, field.len()).ok_or(FrameError::Bounds)?;
                cursor = aligned(end).ok_or(FrameError::Bounds)?;
                self.reserve(cursor)?;
                *offset = aligned_w35_step::wire_offset(end).ok_or(FrameError::Bounds)?;
                self.storage.extend_from_slice(field);
                self.storage.resize(self.start + cursor, 0);
            }
            cursor = layout::epoch_end(cursor, usize::MAX).ok_or(FrameError::Bounds)?;
            self.reserve(cursor)?;
            self.storage.extend_from_slice(&row.epoch.to_le_bytes());
            self.write_entry(written, offsets)?;
            written += 1;
        }
        if !aligned_step::complete(written, count) {
            return Err(FrameError::Directory);
        }
        // reserve preserves the aligned prefix across relocation. Each completed
        // entry records the previous cursor and all three ends before padding.
        // Exact iterator exhaustion seals the directory, even for zero rows.
        Ok(AlignedFrameRef {
            bytes: self.storage.get(self.start..).ok_or(FrameError::Bounds)?,
            count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_at_host_and_wire_limits() {
        let entry = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        assert_eq!(layout::offsets(&entry), Ok([0x03020100, 0x07060504, 0x0b0a0908, 0x0f0e0d0c]));
        assert_eq!(layout::offsets(&entry[..15]), Err(FrameError::Bounds));
        assert_eq!(layout::word(&entry, usize::MAX), Err(FrameError::Bounds));
        assert_eq!(layout::header_count(&[], 1, false), Err(FrameError::Alignment));
        assert_eq!(layout::header_count(&[], 0, false), Err(FrameError::Bounds));
        assert_eq!(layout::header_count(&entry, 0, false), Err(FrameError::Magic));
        assert_eq!(layout::header_count(&entry, 0, true), Err(FrameError::Version));
        assert_eq!(aligned_step::entry_span(0, HEADER, ENTRY), Some((16, 32)));
        assert_eq!(aligned_step::entry_span(1, HEADER, ENTRY), Some((32, 48)));
        assert_eq!(aligned_step::entry_span(0, usize::MAX - ENTRY, ENTRY), Some((usize::MAX - ENTRY, usize::MAX)));
        assert_eq!(aligned_step::entry_span(0, usize::MAX - ENTRY + 1, ENTRY), None);
        assert_eq!(aligned_step::entry_span(usize::MAX, HEADER, ENTRY), None);
        let last = (u32::MAX as usize - HEADER) / ENTRY;
        assert_eq!(payload(last), Some(u32::MAX as usize - 15));
        assert_eq!(payload(last + 1), None);
        assert_eq!(payload(usize::MAX), None);
        assert_eq!(aligned(usize::MAX - 7), Some(usize::MAX - 7));
        assert_eq!(aligned(usize::MAX - 6), None);
        assert_eq!(layout::epoch_end(8, 16), Some(16));
        assert_eq!(layout::epoch_end(8, 15), None);
        assert_eq!(layout::epoch_end(usize::MAX - 7, usize::MAX), None);
        assert_eq!(layout::capacity(usize::MAX), None);
        assert_eq!(layout::capacity(16), Some(23));
    }

    #[test]
    fn the_first_invalid_field_precedes_a_missing_epoch() {
        let mut bytes = [0; 40];
        let offsets = [8, 9, 17, 25];
        assert_eq!(layout::read_entry(&bytes, 8, offsets), Ok(40));
        assert_eq!(layout::read_entry(&bytes[..39], 8, offsets), Err(FrameError::Bounds));
        assert_eq!(layout::read_entry(&bytes, 0, offsets), Err(FrameError::Directory));
        for at in [9, 17, 25] {
            bytes[at] = 1;
            assert_eq!(layout::read_entry(&bytes[..39], 8, offsets), Err(FrameError::Padding));
            bytes[at] = 0;
        }
        assert_eq!(layout::read_entry(&bytes, 8, [8, 9, 15, 25]), Err(FrameError::Directory));
        assert_eq!(layout::read_entry(&bytes, 8, [8, 9, 17, 23]), Err(FrameError::Directory));
        assert_eq!(layout::read_entry(&bytes, 8, [8, 9, 17, usize::MAX]), Err(FrameError::Bounds));
        assert_eq!(layout::read_entry(&bytes, 8, [8; 4]), Ok(16));
    }

    fn sample(epoch: u64) -> FrameRow<'static> {
        FrameRow {
            key: b"k",
            value: b"ABCDEFGHI",
            label: b"xy",
            epoch,
        }
    }

    #[test]
    fn round_trip_reuses_storage_and_borrows_every_field() {
        let mut builder = AlignedFrameBuilder::default();
        for n in [0, 1, 1000, 1] {
            let frame = builder.build((0..n).map(|i| sample(i as u64))).unwrap();
            let bytes = frame.as_bytes();
            assert_eq!(frame.len(), n);
            assert_eq!(AlignedFrameRef::parse(bytes).unwrap().len(), n);
            assert!(frame.row(n).is_none());
            assert_eq!(bytes.len(), 16 + 56 * n);
            for (i, row) in frame.rows().enumerate() {
                assert_eq!(
                    row,
                    AlignedRowView {
                        key: b"k",
                        value: b"ABCDEFGHI",
                        label: b"xy",
                        epoch: &(i as u64).to_le_bytes()
                    }
                );
                let start = HEADER + n * ENTRY + i * 40;
                for (field, delta) in [
                    (row.key, 0),
                    (row.value, 8),
                    (row.label, 24),
                    (&row.epoch[..], 32),
                ] {
                    assert_eq!(field.as_ptr(), bytes[start + delta..].as_ptr());
                    assert_eq!(field.as_ptr().align_offset(8), 0);
                }
            }
            if n == 1 {
                assert_eq!(
                    &bytes[..32],
                    b"RTDBAF01\x01\0\0\0\x01\0\0\0 \0\0\0!\0\0\0\x31\0\0\0:\0\0\0"
                );
            }
        }
        let frame = builder
            .build(std::iter::once(FrameRow {
                key: &[],
                value: &[],
                label: &[],
                epoch: u64::MAX,
            }))
            .unwrap();
        assert_eq!(frame.row(0).unwrap().epoch, &[255; 8]);
    }

    #[test]
    fn cancelled_consumer_leaves_a_sibling_on_the_original_allocation() {
        use std::sync::Arc;

        let mut builder = AlignedFrameBuilder::default();
        let frame = builder.build(std::iter::once(sample(19))).unwrap();
        let address = frame.row(0).unwrap().value.as_ptr();
        let original = Arc::new(builder);
        let mut reader = original.clone();
        let cancelled = async move {
            std::future::pending::<()>().await;
            drop(original);
        };
        assert!(Arc::get_mut(&mut reader).is_none());
        drop(cancelled);
        let old = AlignedFrameRef::parse(&reader.storage[reader.start..]).unwrap().row(0).unwrap();
        assert_eq!(old.value.as_ptr(), address);
        assert_eq!(old.epoch, &19u64.to_le_bytes());
        let replacement = Arc::get_mut(&mut reader).unwrap().build(std::iter::once(sample(20))).unwrap();
        assert_eq!(replacement.row(0).unwrap().epoch, &20u64.to_le_bytes());
    }

    #[test]
    fn exclusive_end_distinguishes_data_zero_from_padding() {
        let mut builder = AlignedFrameBuilder::default();
        let encode = |value: &'static [u8]| FrameRow { key: b"", value, label: b"", epoch: 1 };
        let first = builder.build([encode(b"x")].into_iter()).unwrap();
        let bytes = first.as_bytes().to_vec();
        let second = builder.build([encode(b"x\0")].into_iter()).unwrap();
        assert_eq!(&bytes[32..], &second.as_bytes()[32..]);
        assert_ne!(layout::word(&bytes, 24), layout::word(second.as_bytes(), 24));
        let parsed = AlignedFrameRef::parse(second.as_bytes()).unwrap();
        assert_eq!(parsed.row(0).unwrap().value, b"x\0");
    }

    #[test]
    fn reject_shift_truncation_trailing_bytes_and_noncanonical_directory() {
        #[repr(align(8))]
        struct Block([u8; 136]);
        let mut builder = AlignedFrameBuilder::default();
        let frame = builder.build([sample(0), sample(1)].into_iter()).unwrap();
        let bytes = frame.as_bytes();
        let mut block = Block([0; 136]);
        assert!(layout::borrow_row(bytes, 2, usize::MAX).is_none());
        assert!(layout::borrow_row(&bytes[..127], 2, 1).is_none());
        assert!(layout::borrow_row(&bytes[..47], 2, 1).is_none());
        assert_eq!(layout::borrow_row(bytes, 2, 1).unwrap()[3], &1u64.to_le_bytes());
        assert_eq!(layout::check_directory(&block.0[..16], 0), Ok(()));
        assert_eq!(layout::check_directory(&block.0[..17], 0), Err(FrameError::Bounds));
        assert_eq!(layout::check_directory(&block.0, usize::MAX), Err(FrameError::Bounds));
        block.0[..128].copy_from_slice(bytes);
        block.0[49] = 1;
        block.0[32..36].copy_from_slice(&48u32.to_le_bytes());
        assert_eq!(layout::check_directory(&block.0, 2), Err(FrameError::Padding));
        block.0[49] = 0;
        assert_eq!(layout::check_directory(&block.0, 2), Err(FrameError::Directory));
        block.0[1..129].copy_from_slice(bytes);
        assert!(matches!(
            AlignedFrameRef::parse(&block.0[1..129]),
            Err(FrameError::Alignment)
        ));
        for end in 0..bytes.len() {
            assert!(AlignedFrameRef::parse(&bytes[..end]).is_err());
        }
        block.0[..128].copy_from_slice(bytes);
        assert!(AlignedFrameRef::parse(&block.0).is_err());
        for (at, bad) in [
            (0, 0u32),
            (8, 2),
            (12, u32::MAX),
            (16, 49),
            (20, 47),
            (24, 50),
            (28, u32::MAX),
            (32, 48),
            (32, 40),
            (32, 96),
            (49, 1),
        ] {
            block.0[..128].copy_from_slice(bytes);
            block.0[at..at + 4].copy_from_slice(&bad.to_le_bytes());
            assert!(
                AlignedFrameRef::parse(&block.0[..128]).is_err(),
                "{at} {bad}"
            );
        }
    }

    #[test]
    fn built_directory_matches_wire_after_failure_growth_and_reuse() {
        let mut builder = AlignedFrameBuilder::default();
        for size in [0, 7, 8, 9, 65_537, 1, 0] {
            let value = vec![0x81; size];
            let failed = [Ok(sample(3)), Err(FrameError::Projection)];
            assert!(matches!(
                builder.try_build(failed.into_iter()),
                Err(FrameError::Projection)
            ));
            let rows = [3, u64::MAX, 3].into_iter().map(|epoch| FrameRow {
                key: b"",
                value: &value,
                label: b"route",
                epoch,
            });
            let built = builder.build(rows).unwrap();
            let wire = AlignedFrameRef::parse(built.as_bytes()).unwrap();
            assert_eq!(wire.len(), 3);
            assert!(wire.rows().eq(built.rows()));
            for (index, epoch) in [3, u64::MAX, 3].into_iter().enumerate() {
                let row = wire.row(index).unwrap();
                assert_eq!(row.key, b"");
                assert_eq!(row.value, value.as_slice());
                assert_eq!(row.label, b"route");
                assert_eq!(row.epoch, &epoch.to_le_bytes());
            }
            assert!(wire.row(3).is_none());
        }
    }
}
