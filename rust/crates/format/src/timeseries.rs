#![forbid(unsafe_code)]

//! Native columnar time-series storage blocks (`TimeSeriesBlock`, `RTDBTS03`) for `valid: "instant"` series.
//!
//! Features:
//! - Delta-of-delta ZigZag bitpacking for monotonic / near-periodic `i64` microsecond timestamps.
//! - Multi-column measurement bundles sharing one timestamp stream and one portable Roaring retraction mask,
//!   with per-column typed buffers (`Int64`, `Float64`, `Bytes`, `Utf8`, `Bool`), per-column validity bitmaps,
//!   and per-page ALP / Gorilla XOR / raw (`Float64`) / delta-zigzag (`Int64`) compression.
//! - A 36-byte fixed header carrying the block's row count, column count, primary column type, and first/last
//!   timestamps, which decoding checks against the timestamps.
//! - Portable [`roaring::RoaringBitmap`] masks: one of the block's own, and cut-stamped [`VersionedRetractions`], which
//!   answer for one row or for all at a cut.

use std::io::Cursor;

pub use roaring::RoaringBitmap;
use rtdb_value::{
    byte_reader::Reader,
    coord::Version,
    error::{Anomaly, Result},
};
use sha2::{Digest, Sha256};

pub use crate::packed_bits::PackedBits;
use crate::packed_cells::PackedCells;

use crate::page_facts::{facts_of_known, flags_of};
use crate::zone_map::{PageZoneMap, label_mask, salted_unit_tag, unit_mask};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_shape;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_store;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_values;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decode_charge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod int_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retraction_cut;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retraction_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_masks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value_tag;

pub use column::{TextCells, TimeSeriesColumn};
pub use value_tag::TimeSeriesValueType;
use block_frame::{Broken, Header, Sections};
use block_shape::Unfit;
use column::{Plain, Unread};
use column_frame::{ColumnFrame, MAX_UNPACKED_BYTES, Misframed};
use decode_charge::DecodeCharge;
use retraction_cut::Deltas;
use retraction_frame::{DeltaFrame, MAX_BITMAP_BYTES, MAX_DELTAS, Misread};
use row_masks::{Beyond, Form};

/// What a decoded block takes beside its rows.
const BLOCK_OVERHEAD_BYTES: usize = 256;

impl TimeSeriesValueType {
    /// The type stored as `tag` ([`value_tag::read_tag`]).
    fn from_byte(tag: u8) -> Result<Self> {
        value_tag::read_tag(tag).ok_or_else(|| damaged("Unknown TimeSeriesBlock value type tag"))
    }
}

/// Zero-copy borrowed typed value from a [`TimeSeriesBlock`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TimeSeriesValueRef<'a> {
    Int64(i64),
    Float64(f64),
    Bytes(&'a [u8]),
    Utf8(&'a str),
    Bool(bool),
}

impl TextCells {
    fn parse(cells: PackedCells) -> Result<Self> {
        let not_text = || damaged("TimeSeriesBlock Utf8 column contains invalid UTF-8");
        let (offsets, bytes) = cells.into_parts();
        let text = String::from_utf8(bytes).map_err(|_| not_text())?;
        if !column::parts_text(&text, &offsets) { return Err(not_text()); }
        Ok(Self { offsets, text })
    }

    pub fn get(&self, at: usize) -> Option<&str> {
        let ends = self.offsets.get(at..)?.first_chunk::<2>()?;
        self.text.get(ends[0] as usize..ends[1] as usize)
    }
}

impl TimeSeriesColumn {
    /// Builds a contiguous `Bytes` column from a slice of byte slices.
    pub fn from_bytes<B: AsRef<[u8]>>(items: &[B]) -> Result<Self> {
        let cells: Vec<&[u8]> = items.iter().map(|item| item.as_ref()).collect();
        column_store::pack(&cells)
            .map(Self::Bytes)
            .ok_or_else(|| invalid("TimeSeriesBlock Bytes column exceeds u32 offset range"))
    }

    /// Builds a contiguous `Utf8` column from a slice of string slices.
    pub fn from_utf8<S: AsRef<str>>(items: &[S]) -> Result<Self> {
        let cells: Vec<&[u8]> = items.iter().map(|item| item.as_ref().as_bytes()).collect();
        let cells = column_store::pack(&cells)
            .ok_or_else(|| invalid("TimeSeriesBlock Utf8 column exceeds u32 offset range"))?;
        TextCells::parse(cells).map(Self::Utf8)
    }

    /// Builds a bitpacked `Bool` column.
    pub fn from_bools(items: &[bool]) -> Self { Self::Bool(column_store::pack_bits(items)) }

    #[inline]
    pub fn get(&self, index: usize) -> Option<TimeSeriesValueRef<'_>> {
        match self {
            Self::Int64(v) => v.get(index).copied().map(TimeSeriesValueRef::Int64),
            Self::Float64(v) => v.get(index).copied().map(TimeSeriesValueRef::Float64),
            Self::Bytes(cells) => cells.get(index).map(TimeSeriesValueRef::Bytes),
            Self::Utf8(cells) => cells.get(index).map(TimeSeriesValueRef::Utf8),
            Self::Bool(bits) => (index < bits.len()).then(|| TimeSeriesValueRef::Bool(bits.holds(index))),
        }
    }

    /// Approximate in-memory size of this column's buffers in bytes.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Int64(v) => v.len() * std::mem::size_of::<i64>(),
            Self::Float64(v) => v.len() * std::mem::size_of::<f64>(),
            Self::Bytes(cells) => (cells.len() + 1) * std::mem::size_of::<u32>() + cells.data().len(),
            Self::Utf8(cells) => (cells.len() + 1) * std::mem::size_of::<u32>() + cells.text.len(),
            Self::Bool(bits) => std::mem::size_of_val(bits.words()),
        }
    }

    fn encode_raw(&self, out: &mut Vec<u8>) {
        if let Self::Float64(values) = self {
            out.extend_from_slice(&crate::alp::AlpBlock::encode(values));
        } else {
            self.write_plain(out);
        }
    }

    fn decode_raw(value_type: TimeSeriesValueType, row_count: usize, input: &[u8]) -> Result<Self> {
        Ok(match column::read_plain(value_type, row_count, input).map_err(unread)? {
            Plain::Integers(values) => Self::Int64(values),
            Plain::Floats => Self::Float64(crate::alp::AlpBlock::selected(input, row_count, 0..row_count)?),
            Plain::Cells(cells) if value_type == TimeSeriesValueType::Utf8 => Self::Utf8(TextCells::parse(cells)?),
            Plain::Cells(cells) => Self::Bytes(cells),
            Plain::Bits(bits) => Self::Bool(bits),
        })
    }
}

/// One named measurement column inside an `RTDBTS03` [`TimeSeriesBlock`].
#[derive(Clone, Debug, PartialEq)]
struct TimeSeriesNamedColumn {
    pub name: String,
    pub values: TimeSeriesColumn,
    /// Optional bitpacked validity bitmap (`1` = valid, `0` = null). `None` means all rows are non-null.
    pub validity: Option<PackedBits>,
}

impl TimeSeriesNamedColumn {
    pub fn heap_bytes(&self) -> usize {
        self.name.len()
            + self.values.heap_bytes()
            + self.validity.as_ref().map_or(0, |valid| std::mem::size_of_val(valid.words()))
    }
}

/// The mask that a block carries itself.
#[derive(Clone, Debug, PartialEq, Eq)]
struct RetractionBitmap {
    len: usize,
    bitmap: RoaringBitmap,
}

impl RetractionBitmap {
    /// Creates an empty retraction bitmap covering `len` rows.
    pub fn new(len: usize) -> Self {
        Self { len, bitmap: RoaringBitmap::new() }
    }

    /// Constructs a retraction bitmap from an existing [`RoaringBitmap`], verifying all indices lie in `0..len`.
    fn from_roaring(len: usize, bitmap: RoaringBitmap) -> Result<Self> {
        if !row_masks::within(bitmap.max(), len) {
            return Err(damaged("RetractionBitmap contains row index beyond block length"));
        }
        Ok(Self { len, bitmap })
    }

    #[inline]
    pub fn retracted_count(&self) -> usize {
        self.bitmap.len() as usize
    }

    /// Approximate serialized/in-memory container footprint in bytes.
    pub fn estimated_memory_bytes(&self) -> usize {
        self.bitmap.serialized_size()
    }

    /// Container-level retraction of every index in half-open range `start..end`.
    /// Returns the number of newly retracted rows.
    pub fn retract_index_range(&mut self, start: usize, end: usize) -> usize {
        row_masks::rows_of(start, end, self.len).map_or(0, |rows| self.bitmap.insert_range(rows) as usize)
    }

    /// Portable, deterministic binary encoding using `roaring`'s standard portable format.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        let form = row_masks::form_of(self.retracted_count(), self.len);
        out.push(row_masks::byte_of(form));
        match form {
            Form::Nothing | Form::Everything => Ok(()),
            Form::Listed => encode_roaring(&self.bitmap, out),
        }
    }

    pub fn decode(len: usize, input: &mut &[u8]) -> Result<Self> {
        if len > u32::MAX as usize {
            return Err(damaged("RetractionBitmap row count exceeds u32"));
        }
        let mut left = Reader::new(*input);
        let mode = left.u8().map_err(|_| damaged("RetractionBitmap mode byte truncated"))?;
        *input = left.left();
        match row_masks::form_in(mode) {
            Some(Form::Nothing) => Ok(Self::new(len)),
            Some(Form::Everything) => {
                let mut bm = Self::new(len);
                bm.retract_index_range(0, len);
                Ok(bm)
            }
            Some(Form::Listed) => {
                let bitmap = retraction_frame::read_bitmap(input).map_err(misread)?;
                Self::from_roaring(len, roaring(bitmap)?)
            }
            None => Err(damaged("Unknown RetractionBitmap encoding mode")),
        }
    }
}

/// MVCC versioned retraction state for one immutable block.
///
/// `base` holds retractions sealed at block creation or compacted through a history floor.
/// `deltas` holds cut-stamped retraction bitmaps, and [`Deltas`] keeps them ascending by [`Version`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionedRetractions {
    base: RoaringBitmap,
    deltas: Deltas<RoaringBitmap>,
}

impl VersionedRetractions {
    pub fn new(base: RoaringBitmap) -> Self {
        Self { base, deltas: Deltas::new() }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    #[inline]
    pub fn base(&self) -> &RoaringBitmap {
        &self.base
    }

    #[inline]
    pub fn deltas(&self) -> &[(Version, RoaringBitmap)] {
        self.deltas.all()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.base.is_empty() && self.deltas.is_empty()
    }

    /// Computes the full effective retraction mask at MVCC snapshot `cut`
    /// (`base` union all deltas with `committed_at <= cut`).
    pub fn effective_at(&self, cut: Version) -> RoaringBitmap {
        row_masks::gathered(self.base.clone(), &self.deltas, cut, |held, more| held | more)
    }

    /// O(1) point check (with zero heap allocation) whether `row_idx` is retracted at `cut`.
    #[inline]
    pub fn is_retracted_at(&self, row_idx: u32, cut: Version) -> bool {
        retraction_cut::masked_at(self.base.contains(row_idx), self.deltas.all(), cut, |bm| bm.contains(row_idx))
    }

    /// Records a cut-stamped retraction delta at `committed_at`, merging into an existing entry
    /// for the same `Version` or inserting in sorted order.
    ///
    /// Returns the number of newly retracted rows relative to `effective_at(committed_at)`.
    pub fn record_delta(&mut self, committed_at: Version, retracted: RoaringBitmap) -> usize {
        row_masks::record(
            &self.base, &mut self.deltas, committed_at, retracted,
            |held, gone| held - gone, |held, new| held | new, |mask| mask.len() as usize,
        )
    }

    /// Folds all deltas with `committed_at <= floor` into `base`, pruning them from `deltas`.
    pub fn compact_through(&mut self, floor: Version) {
        let base = std::mem::take(&mut self.base);
        self.base = row_masks::folded(base, &mut self.deltas, floor, |held, more| held | more);
    }

    /// Rewinds in place by dropping all deltas committed strictly after `cut` (for in-place restore).
    pub fn rewind(&mut self, cut: Version) {
        self.deltas.rewind(cut);
    }

    /// Validates that every row index in `base` and every delta lies strictly below `row_count`.
    pub fn validate_row_count(&self, row_count: usize) -> Result<()> {
        row_masks::each_fits(&self.base, self.deltas(), |mask| row_masks::within(mask.max(), row_count)).map_err(|beyond| {
            invalid(match beyond {
                Beyond::Base => "VersionedRetractions base contains out-of-bounds row index",
                Beyond::Delta => "VersionedRetractions delta contains out-of-bounds row index",
            })
        })
    }

    /// Exact binary encoding for durable WAL / catalog persistence.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.deltas().len() as u64 > MAX_DELTAS {
            return Err(invalid("VersionedRetractions delta count exceeds limit"));
        }
        if self.base.is_empty() {
            rtdb_value::varint::append(out, 0);
        } else {
            encode_roaring(&self.base, out)?;
        }
        rtdb_value::varint::append(out, self.deltas().len() as u64);
        for (ver, bm) in self.deltas() {
            encode_delta(*ver, bm, out)?;
        }
        Ok(())
    }

    pub fn decode_exact(bytes: &[u8]) -> Result<Self> {
        let frames = retraction_frame::read_retractions(bytes).map_err(misread)?;
        let base = if frames.base.is_empty() { RoaringBitmap::new() } else { roaring(frames.base)? };
        let mut deltas = Deltas::new();
        for frame in &frames.deltas {
            let retracted = roaring(frame.bitmap)?;
            if retracted.is_empty() {
                return Err(damaged("VersionedRetractions delta bitmap must not be empty"));
            }
            if !deltas.push(frame.version, retracted) { return Err(misread(Misread::Order)); }
        }
        Ok(Self { base, deltas })
    }
}

/// Native columnar time-series storage block (`RTDBTS03`) for `valid: "instant"` series.
///
/// Supports single-column series as well as multi-column measurement bundles sharing one
/// delta-of-delta timestamp stream and one portable Roaring retraction mask.
#[derive(Clone, Debug, PartialEq)]
pub struct TimeSeriesBlock {
    timestamps: Vec<i64>,
    columns: Vec<TimeSeriesNamedColumn>,
    retractions: RetractionBitmap,
}

impl TimeSeriesBlock {
    /// Constructs a non-null multi-column measurement bundle sharing one timestamp stream.
    pub fn from_columns(
        timestamps: Vec<i64>,
        columns: Vec<(String, TimeSeriesColumn)>,
    ) -> Result<Self> {
        let bundle = columns
            .into_iter()
            .map(|(name, values)| (name, values, None))
            .collect();
        Self::new_bundle(timestamps, bundle)
    }

    /// Constructs a multi-column measurement bundle with optional per-column validity bitmaps.
    pub fn new_bundle(
        timestamps: Vec<i64>,
        columns: Vec<(String, TimeSeriesColumn, Option<PackedBits>)>,
    ) -> Result<Self> {
        block_shape::fits(columns.len(), &timestamps).map_err(unfit)?;

        let len = timestamps.len();
        let mut named = Vec::with_capacity(columns.len());
        for (name, values, validity) in columns {
            let taken = named.iter().any(|column: &TimeSeriesNamedColumn| column.name == name);
            block_shape::column_fits(len, name.len(), taken, values.len(), validity.as_ref().map(PackedBits::len))
                .map_err(|why| if why == Unfit::SameName { invalid(format!("{}: {name}", why.reason())) } else { unfit(why) })?;
            let validity = block_shape::kept_mask(validity);
            named.push(TimeSeriesNamedColumn { name, values, validity });
        }

        Ok(Self {
            timestamps,
            columns: named,
            retractions: RetractionBitmap::new(len),
        })
    }

    /// Computes the canonical 32-byte SHA-256 block identity of encoded `RTDBTS03` bytes.
    pub fn content_block_id(encoded: &[u8]) -> [u8; 32] {
        Sha256::digest(encoded).into()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.timestamps.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    #[inline]
    pub fn timestamps(&self) -> &[i64] {
        &self.timestamps
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`new_bundle` is the only constructor and refuses a block without a column.")]
    fn primary(&self) -> &TimeSeriesNamedColumn { &self.columns[0] }

    /// Primary (column 0) value buffer, preserving ergonomic single-column access.
    #[inline]
    pub fn values(&self) -> &TimeSeriesColumn {
        &self.primary().values
    }

    fn named_column(&self, name: &str) -> Option<&TimeSeriesNamedColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub fn column(&self, name: &str) -> Option<&TimeSeriesColumn> {
        self.named_column(name).map(|column| &column.values)
    }

    /// Approximate in-memory footprint in bytes for `MemoryBudget` reservation.
    pub fn estimated_memory_bytes(&self) -> usize {
        let cols_bytes: usize = self.columns.iter().map(TimeSeriesNamedColumn::heap_bytes).sum();
        self.timestamps.len() * std::mem::size_of::<i64>()
            + cols_bytes
            + self.retractions.estimated_memory_bytes()
            + BLOCK_OVERHEAD_BYTES
    }

    /// Builds a salted [`PageZoneMap`] summarizing this `valid: "instant"` block. Each row has one of `labels` and one of
    /// `units`, where there are any.
    pub fn to_zone_map(
        &self,
        zone_map_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> PageZoneMap {
        let Some((&first, &last)) = self.timestamps.first().zip(self.timestamps.last()) else {
            return PageZoneMap::empty();
        };
        let page = facts_of_known(first, last.saturating_add(1), !labels.is_empty(), units, |unit| salted_unit_tag(zone_map_salt, unit));
        PageZoneMap {
            label_bloom_or_bitset: label_mask(zone_map_salt, labels.iter().copied()),
            erasure_unit_bloom: unit_mask(zone_map_salt, units.iter()),
            all_erased_before_epoch: page.erased_before,
            min_valid_from: page.first,
            max_valid_to: page.last,
            flags: flags_of(&page, false),
            single_unit_salted_tag: page.common,
        }
    }

    /// Encodes this block into the compact `RTDBTS03` binary format.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Encodes this block into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        let ts_bytes = crate::dod::DodBlock::encode(&self.timestamps);
        let retracted = self.retractions.retracted_count() > 0;
        let tag = value_tag::tag_of(&self.values().value_type());
        let header = block_shape::header_of(self.columns.len(), &self.timestamps, tag, retracted, ts_bytes.len()).map_err(unfit)?;
        block_frame::write_header(out, &header);
        out.extend_from_slice(&ts_bytes);

        for col in &self.columns {
            let name_bytes = col.name.as_bytes();
            let name_len = u16::try_from(name_bytes.len())
                .map_err(|_| invalid("TimeSeriesBlock column name exceeds u16"))?;
            let mut raw_payload = Vec::new();
            col.values.encode_raw(&mut raw_payload);

            let packed = (col.values.value_type() != TimeSeriesValueType::Float64)
                .then(|| packed_payload(&raw_payload, MAX_UNPACKED_BYTES as usize)).flatten();

            let raw_len = u32::try_from(raw_payload.len())
                .map_err(|_| invalid("TimeSeriesBlock payload exceeds u32"))?;
            let validity = col.validity.as_ref().map(|valid| column_store::word_bytes(valid.words()));
            let frame = ColumnFrame {
                name: name_bytes,
                name_len,
                tag: value_tag::tag_of(&col.values.value_type()),
                validity: validity.as_deref(),
                packed: packed.is_some(),
                raw_len,
                payload: packed.as_deref().unwrap_or(&raw_payload),
            };
            if !column_frame::write_column(out, &frame, header.rows) {
                return Err(invalid("TimeSeriesBlock column has no stored form"));
            }
        }

        if retracted {
            self.retractions.encode_into(out)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn decode(bytes: &[u8]) -> Result<Self> {
        TimeSeriesExtents::read(bytes)?.decode()
    }
}

/// One stored column whose name and value type are read.
struct ColumnExtent<'a> {
    name: &'a str,
    value_type: TimeSeriesValueType,
    frame: ColumnFrame<'a>,
}

impl<'a> ColumnExtent<'a> {
    fn validity(&self, rows: usize) -> Result<Option<PackedBits>> {
        self.frame.validity
            .map(|bytes| column_values::read_bits(bytes, rows)
                .ok_or_else(|| damaged("TimeSeriesBlock validity bitmap length differs from its rows")))
            .transpose()
    }

    fn payload(&self) -> Result<std::borrow::Cow<'a, [u8]>> {
        if !self.frame.packed { return Ok(std::borrow::Cow::Borrowed(self.frame.payload)); }
        zstd::bulk::decompress(self.frame.payload, self.frame.raw_len as usize)
            .map(std::borrow::Cow::Owned)
            .map_err(|e| damaged(format!("TimeSeriesBlock zstd decompression failed: {e}")))
    }
}

fn unfit(why: Unfit) -> Anomaly { invalid(why.reason()) }

fn unread(why: Unread) -> Anomaly {
    damaged(match why {
        Unread::Short => "TimeSeriesBlock column has fewer bytes than rows",
        Unread::Values(why) => why.reason(),
        Unread::Bits => "Bool column length mismatch",
        Unread::Trailing => "Trailing bytes in TimeSeriesBlock column payload",
    })
}

fn misframed(why: Misframed) -> Anomaly {
    damaged(match why {
        Misframed::NameLength => "TimeSeriesBlock column name length truncated",
        Misframed::EmptyName => "TimeSeriesBlock column name must not be empty",
        Misframed::Name => "TimeSeriesBlock column name truncated",
        Misframed::Kind => "TimeSeriesBlock column header truncated",
        Misframed::Flags => "Unknown TimeSeriesBlock column flags",
        Misframed::Validity => "TimeSeriesBlock validity bitmap truncated",
        Misframed::UnpackedLength => "TimeSeriesBlock uncompressed length truncated",
        Misframed::UnpackedLimit => "TimeSeriesBlock decompressed payload exceeds limit",
        Misframed::PayloadLength => "TimeSeriesBlock payload length truncated",
        Misframed::Payload => "TimeSeriesBlock payload truncated",
    })
}

fn broken(why: Broken) -> Anomaly {
    damaged(match why {
        Broken::Header => "Invalid or truncated RTDBTS03 TimeSeriesBlock header",
        Broken::NoColumns => "TimeSeriesBlock header declares zero columns",
        Broken::Flags => "Unknown TimeSeriesBlock flags",
        Broken::Bounds => "TimeSeriesBlock header bounds are not its timestamps'",
        Broken::Timestamps => "TimeSeriesBlock timestamps truncated",
        Broken::Column(why) => return misframed(why),
        Broken::FirstColumn => "TimeSeriesBlock header primary value type disagrees with column 0",
        Broken::Trailing => "Trailing bytes in TimeSeriesBlock",
    })
}

/// The sections of an `RTDBTS03` block, each inside its bytes, before a timestamp is unpacked or a column decompressed.
///
/// [`Self::decode_within`] is the only decoder, so a reader states what pays for the block before one is decoded.
pub struct TimeSeriesExtents<'a> {
    header: Header,
    timestamps: &'a [u8],
    columns: Vec<ColumnExtent<'a>>,
    retractions: Option<&'a [u8]>,
}

impl<'a> TimeSeriesExtents<'a> {
    pub fn read(bytes: &'a [u8]) -> Result<Self> {
        let Sections { header, timestamps, columns: frames, retractions } = block_frame::read_block(bytes).map_err(broken)?;
        let mut columns = Vec::with_capacity(frames.len());
        for frame in frames {
            let name = std::str::from_utf8(frame.name)
                .map_err(|_| damaged("TimeSeriesBlock column name is not valid UTF-8"))?;
            columns.push(ColumnExtent { name, value_type: TimeSeriesValueType::from_byte(frame.tag)?, frame });
        }
        Ok(Self { header, timestamps, columns, retractions })
    }

    pub fn row_count(&self) -> usize { self.header.rows as usize }

    /// Whether the columns are exactly these, by name and type and in this order.
    pub fn has_columns(&self, columns: &[(&str, TimeSeriesValueType)]) -> bool {
        self.columns.len() == columns.len()
            && self.columns.iter().zip(columns).all(|(held, (name, value_type))| held.name == *name && held.value_type == *value_type)
    }

    /// The column payloads before compression, as they are declared, with any excess space declared for decompression.
    pub fn payload_bytes(&self) -> u64 {
        self.columns.iter().fold(0, |total, column| total.saturating_add(u64::from(column.frame.raw_len)))
    }

    /// The memory that decoding takes, from the declared lengths alone ([`decode_charge`]).
    fn decoding_bytes(&self) -> usize {
        let rows = self.header.rows;
        let block = DecodeCharge::of(rows)
            .plus((BLOCK_OVERHEAD_BYTES + self.retractions.map_or(0, <[u8]>::len)) as u64);
        let charge = self.columns.iter().fold(block, |charge, column| {
            charge.column(column.frame.name_len, rows, column.frame.raw_len, column.frame.validity.is_some(), column.frame.packed)
        });
        usize::try_from(charge.bytes()).unwrap_or(usize::MAX)
    }

    /// Decodes the block once `charge` accepts the memory that decoding takes, and answers what `charge` answered with it.
    pub fn decode_within<C>(&self, charge: impl FnOnce(usize) -> Result<C>) -> Result<(TimeSeriesBlock, C)> {
        let charged = charge(self.decoding_bytes())?;
        Ok((self.decode()?, charged))
    }

    fn decode(&self) -> Result<TimeSeriesBlock> {
        let Header { rows, first, last, .. } = self.header;
        let rows = rows as usize;
        let (_, timestamps) = crate::dod::scan(self.timestamps, None, Some((rows, first, last)))?;
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let values = TimeSeriesColumn::decode_raw(column.value_type, rows, &column.payload()?)?;
            columns.push((column.name.to_owned(), values, column.validity(rows)?));
        }
        let mut block = TimeSeriesBlock::new_bundle(timestamps, columns).map_err(|error| damaged(error.to_string()))?;
        block.retractions = self.retractions()?;
        Ok(block)
    }

    fn retractions(&self) -> Result<RetractionBitmap> {
        let rows = self.header.rows as usize;
        let Some(mut rest) = self.retractions else { return Ok(RetractionBitmap::new(rows)); };
        let retractions = RetractionBitmap::decode(rows, &mut rest)?;
        if !rest.is_empty() {
            return Err(damaged("Trailing bytes in TimeSeriesBlock"));
        }
        Ok(retractions)
    }
}

/// `raw` compressed, where that is smaller and a reader that opens at most `limit` bytes takes it back.
fn packed_payload(raw: &[u8], limit: usize) -> Option<Vec<u8>> {
    if !block_shape::may_pack(raw.len(), limit) { return None; }
    zstd::bulk::compress(raw, 1).ok().filter(|packed| block_shape::packing_pays(packed.len(), raw.len()))
}

/// The portable form of `bitmap`, where a reader takes one of its size back.
fn roaring_bytes(bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
    if bitmap.serialized_size() as u64 > MAX_BITMAP_BYTES { return Err(oversized()); }
    let mut bytes = Vec::with_capacity(bitmap.serialized_size());
    bitmap.serialize_into(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

fn oversized() -> Anomaly { invalid("RoaringBitmap serialized payload exceeds limit") }

fn encode_roaring(bitmap: &RoaringBitmap, out: &mut Vec<u8>) -> Result<()> {
    if retraction_frame::write_bitmap(out, &roaring_bytes(bitmap)?) { Ok(()) } else { Err(oversized()) }
}

fn encode_delta(version: Version, retracted: &RoaringBitmap, out: &mut Vec<u8>) -> Result<()> {
    let bitmap = roaring_bytes(retracted)?;
    if retraction_frame::write_delta(out, &DeltaFrame { version, bitmap: &bitmap }) { Ok(()) } else { Err(oversized()) }
}

/// The bitmap whose portable form `bytes` are.
fn roaring(bytes: &[u8]) -> Result<RoaringBitmap> {
    let mut cursor = Cursor::new(bytes);
    let bitmap = RoaringBitmap::deserialize_from(&mut cursor).map_err(|error| damaged(error.to_string()))?;
    if cursor.position() != bytes.len() as u64 {
        return Err(damaged("Trailing bytes inside RoaringBitmap payload"));
    }
    Ok(bitmap)
}

fn misread(why: Misread) -> Anomaly {
    damaged(match why {
        Misread::Number(why) => why.reason(),
        Misread::BitmapLimit => "RoaringBitmap serialized payload exceeds limit",
        Misread::Bitmap => "RoaringBitmap payload truncated",
        Misread::DeltaLimit => "VersionedRetractions delta count exceeds limit",
        Misread::Version => "The version of a retraction delta is truncated",
        Misread::Order => "VersionedRetractions deltas must be strictly ascending by Version",
        Misread::Trailing => "Trailing bytes after the retractions of a block",
    })
}

pub(crate) fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_EVENT_DATA, message.to_string())
}

pub(crate) fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_SERIES_BLOCK.says(message) }

#[cfg(test)]
mod tests {
    use super::*;

    fn block_of(timestamps: Vec<i64>, values: TimeSeriesColumn) -> TimeSeriesBlock {
        TimeSeriesBlock::from_columns(timestamps, vec![("value".to_owned(), values)]).unwrap()
    }

    fn cell<'a>(block: &'a TimeSeriesBlock, column: &str, row: usize) -> Option<TimeSeriesValueRef<'a>> {
        block.column(column).and_then(|values| values.get(row))
    }

    #[test]
    fn a_column_shorter_than_its_rows_is_refused_before_it_allocates_them() {
        for value_type in [TimeSeriesValueType::Int64, TimeSeriesValueType::Bytes, TimeSeriesValueType::Utf8] {
            // Reserving this many rows would abort the process.
            assert!(TimeSeriesColumn::decode_raw(value_type, usize::MAX / 16, &[0; 64]).is_err());
            assert!(TimeSeriesColumn::decode_raw(value_type, 65, &[0; 64]).is_err());
            assert_eq!(TimeSeriesColumn::decode_raw(value_type, 64, &[0; 64]).unwrap().len(), 64);
        }
    }

    #[test]
    fn a_payload_is_compressed_only_where_a_reader_opens_it_again() {
        let raw = [7; 256];
        let packed = packed_payload(&raw, raw.len()).unwrap();
        assert_eq!(zstd::bulk::decompress(&packed, raw.len()).unwrap(), raw);
        assert!(packed_payload(&raw, raw.len() - 1).is_none());
        assert!(packed_payload(&raw[..63], raw.len()).is_none());
    }

    #[test]
    fn more_retraction_deltas_than_a_reader_takes_are_not_written() {
        let one = RoaringBitmap::from_iter([1]);
        let mut deltas = Deltas::new();
        for at in 0..=MAX_DELTAS { assert!(deltas.push(Version(at), one.clone())); }
        let mut held = VersionedRetractions { base: RoaringBitmap::new(), deltas };
        assert!(held.encode().is_err());
        held.deltas.rewind(Version(MAX_DELTAS - 1));
        assert!(held.encode().is_ok());
    }

    #[test]
    fn one_retracted_row_of_65536_is_stored_in_under_32_bytes() {
        let mask = RetractionBitmap::from_roaring(65_536, RoaringBitmap::from_iter([42_123])).unwrap();
        assert_eq!(mask.retracted_count(), 1);

        let mut encoded = Vec::new();
        mask.encode_into(&mut encoded).unwrap();
        assert!(encoded.len() < 32, "{} bytes", encoded.len());
        assert!(mask.estimated_memory_bytes() < 32);

        let mut slice = encoded.as_slice();
        let decoded = RetractionBitmap::decode(65_536, &mut slice).unwrap();
        assert!(slice.is_empty());
        assert_eq!(decoded, mask);

        // Out-of-bounds bit is refused.
        let mut oob = RoaringBitmap::new();
        oob.insert(65_536);
        assert!(RetractionBitmap::from_roaring(65_536, oob).is_err());
    }

    #[test]
    fn a_declared_retraction_size_is_held_to_its_limit_and_to_the_bytes_at_hand() {
        let refusal = |numbers: &[u64]| {
            let mut bytes = Vec::new();
            for &number in numbers { rtdb_value::varint::append(&mut bytes, number); }
            VersionedRetractions::decode_exact(&bytes).unwrap_err().message.unwrap_or_default()
        };
        assert!(refusal(&[0, MAX_DELTAS + 1]).contains("exceeds limit"));
        assert!(refusal(&[0, MAX_DELTAS]).contains("truncated"));
        assert!(refusal(&[MAX_BITMAP_BYTES + 1]).contains("exceeds limit"));
        assert!(refusal(&[MAX_BITMAP_BYTES]).contains("truncated"));
    }

    #[test]
    fn versioned_retractions_enforce_exact_mvcc_snapshot_isolation_and_compaction() {
        let mut vr = VersionedRetractions::empty();
        // Retract rows 100..200 at Version(8) and rows 500..600 at Version(12).
        let mut delta_v8 = RoaringBitmap::new();
        delta_v8.insert_range(100..200);
        assert_eq!(vr.record_delta(Version(8), delta_v8), 100);

        // Re-recording overlapping rows at Version(8) counts only newly retracted rows.
        let mut delta_v8_extra = RoaringBitmap::new();
        delta_v8_extra.insert_range(150..250);
        assert_eq!(vr.record_delta(Version(8), delta_v8_extra), 50);

        let mut delta_v12 = RoaringBitmap::new();
        delta_v12.insert_range(500..600);
        assert_eq!(vr.record_delta(Version(12), delta_v12), 100);

        // VersionedRetractions binary round-trip.
        let decoded_vr = VersionedRetractions::decode_exact(&vr.encode().unwrap()).unwrap();
        assert_eq!(decoded_vr, vr);

        // Snapshot at cut = 5 sees ALL rows live (including 100..250 and 500..600).
        assert!(!decoded_vr.is_retracted_at(150, Version(5)));
        assert_eq!(decoded_vr.effective_at(Version(5)).len(), 0);

        // Snapshot at cut = 8 hides rows 100..250, keeps 500..600 live.
        assert!(decoded_vr.is_retracted_at(150, Version(8)));
        assert!(!decoded_vr.is_retracted_at(550, Version(8)));
        assert_eq!(decoded_vr.effective_at(Version(8)).len(), 150);

        // Snapshot at cut = 12 hides both 100..250 and 500..600.
        assert_eq!(decoded_vr.effective_at(Version(12)).len(), 250);

        // Compact through Version(8): folds Version(8) delta into base, keeps Version(12) delta.
        let mut compacted = decoded_vr.clone();
        compacted.compact_through(Version(8));
        assert_eq!(compacted.base().len(), 150);
        assert_eq!(compacted.deltas().len(), 1);
        assert_eq!(compacted.deltas()[0].0, Version(12));
        assert_eq!(compacted.effective_at(Version(8)), decoded_vr.effective_at(Version(8)));
        assert_eq!(compacted.effective_at(Version(12)), decoded_vr.effective_at(Version(12)));
        assert_eq!(VersionedRetractions::decode_exact(&compacted.encode().unwrap()).unwrap(), compacted);
    }

    #[test]
    fn a_block_of_many_columns_round_trips() {
        let ts = vec![1_000, 2_000, 3_000, 4_000, 5_000];
        let temp = TimeSeriesColumn::Float64(vec![20.5, 21.0, 21.25, 22.0, 22.5]);
        let cpu = TimeSeriesColumn::Int64(vec![10, 0, 30, 40, 50]);
        let cpu_validity = PackedBits::masked(vec![0b11101], 5); // row 1 is null
        let tag = TimeSeriesColumn::from_utf8(&["ok", "warn", "ok", "hot", "ok"]).unwrap();
        let active = TimeSeriesColumn::from_bools(&[true, true, false, true, true]);

        let block = TimeSeriesBlock::new_bundle(
            ts,
            vec![
                ("temp".to_owned(), temp, None),
                ("cpu".to_owned(), cpu, cpu_validity),
                ("tag".to_owned(), tag, None),
                ("active".to_owned(), active, None),
            ],
        )
        .unwrap();

        let encoded = block.encode().unwrap();
        assert_eq!(&encoded[0..8], b"RTDBTS03");
        let header = block_frame::read_header(&mut encoded.as_slice()).unwrap();
        assert_eq!((header.rows, header.columns), (5, 4));
        assert_eq!(header.tag, value_tag::tag_of(&TimeSeriesValueType::Float64));
        assert_eq!((header.first, header.last), (1_000, 5_000));

        let decoded = TimeSeriesBlock::decode(&encoded).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(cell(&decoded, "temp", 1), Some(TimeSeriesValueRef::Float64(21.0)));
        assert_eq!(cell(&decoded, "tag", 2), Some(TimeSeriesValueRef::Utf8("ok")));
        assert_eq!(cell(&decoded, "active", 2), Some(TimeSeriesValueRef::Bool(false)));
        assert_eq!(cell(&decoded, "active", 5), None);
        assert_eq!(cell(&decoded, "absent", 0), None);
    }

    #[test]
    fn round_trip_12000_timestamps_exceeds_3x_compression_over_raw_rows() {
        let n = 12_000usize;
        let base_ts: i64 = 1_700_000_000_000_000;
        let mut timestamps = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut ts = base_ts;
        for i in 0..n {
            let jitter = ((i * 7) % 11) as i64 - 5;
            ts += 100_000 + jitter;
            timestamps.push(ts);
            values.push(10_000 + (i as i64 * 3) + (i % 5) as i64);
        }

        let block = block_of(timestamps.clone(), TimeSeriesColumn::Int64(values.clone()));
        let encoded = block.encode().unwrap();

        let raw_pair_bytes = n * 16;
        let ratio = raw_pair_bytes as f64 / encoded.len() as f64;
        assert!(
            ratio > 3.0,
            "Expected > 3x compression ratio over raw (i64, i64) storage, got {ratio:.2}x (raw={raw_pair_bytes}, encoded={})",
            encoded.len()
        );

        let decoded = TimeSeriesBlock::decode(&encoded).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(decoded.timestamps(), timestamps.as_slice());
        assert_eq!(cell(&decoded, "value", 5_432), Some(TimeSeriesValueRef::Int64(values[5_432])));
    }

    #[test]
    fn each_column_type_round_trips_with_its_nulls() {
        for values in [
            TimeSeriesColumn::Int64(vec![1, 0, -5, 42, 0]),
            TimeSeriesColumn::Float64(vec![1.25, 1.5, 1.75, 2.0, 2.25]),
            TimeSeriesColumn::from_bytes(&[b"aa".as_slice(), b"bbb", b"", b"cccc", b"d"]).unwrap(),
            TimeSeriesColumn::from_utf8(&["alpha", "beta", "gamma", "", "omega"]).unwrap(),
            TimeSeriesColumn::from_bools(&[true, false, true, true, false]),
        ] {
            for validity in [None, PackedBits::masked(vec![0b01101], 5)] {
                let block = TimeSeriesBlock::new_bundle(
                    vec![10, 20, 30, 40, 50], vec![("value".to_owned(), values.clone(), validity)],
                ).unwrap();
                assert_eq!(TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap(), block);
            }
        }
    }

    #[test]
    fn a_block_keeps_the_mask_that_it_carries() {
        let bare = block_of((0..100).collect(), TimeSeriesColumn::Int64((0..100).collect()));
        for gone in [0..0, 0..100, 7..31] {
            let mut block = bare.clone();
            block.retractions = RetractionBitmap::from_roaring(100, gone.clone().collect()).unwrap();
            let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
            assert_eq!(decoded, block);
            assert_eq!(decoded == bare, gone.is_empty(), "a mask is part of what two blocks differ in");
        }
    }

    fn special_floats() -> Vec<f64> {
        vec![
            0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, f64::from_bits(0x7ff8_dead_beef_0001),
            f64::from_bits(0xfff4_0000_0000_0abc), f64::from_bits(1), -f64::from_bits(0x000f_ffff_ffff_ffff), f64::MIN_POSITIVE,
            f64::MAX, f64::MIN, 1.0, 1.0, 1.0 + f64::EPSILON,
        ]
    }

    fn float_bits(block: &TimeSeriesBlock) -> Vec<u64> {
        let TimeSeriesColumn::Float64(values) = block.values() else { panic!("a Float64 block") };
        values.iter().map(|value| value.to_bits()).collect()
    }

    #[test]
    fn float64_blocks_round_trip_bit_exact_across_special_constant_smooth_and_random_values() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let random: Vec<f64> = (0..2_000).map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            f64::from_bits(seed)
        }).collect();
        for values in [
            special_floats(),
            vec![-0.0; 500],
            (0..3_000).map(|i| 18.0 + (f64::from(i) * 0.002).sin() * 4.0).collect(),
            random,
        ] {
            let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| 1_700_000_000_000_000 + i * 1_000_000).collect();
            let block = block_of(timestamps.clone(), TimeSeriesColumn::Float64(values.clone()));
            let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
            assert_eq!(decoded.timestamps(), timestamps.as_slice());
            assert_eq!(float_bits(&decoded), values.iter().map(|value| value.to_bits()).collect::<Vec<_>>());
        }
    }

    #[test]
    fn a_smooth_float64_series_is_stored_at_least_five_times_smaller_than_raw_rows() {
        let n = 20_000usize;
        let timestamps: Vec<i64> = (0..n as i64).map(|i| 1_700_000_000_000_000 + i * 10_000_000 + (i * 7) % 3).collect();
        let gauge: Vec<f64> = (0..n).map(|i| 50.0 + ((i as f64 * 0.0005).sin() * 64.0).round() / 8.0).collect();
        let encoded = block_of(timestamps, TimeSeriesColumn::Float64(gauge)).encode().unwrap();
        let ratio = (n * 16) as f64 / encoded.len() as f64;
        assert!(ratio >= 5.0, "{ratio:.1}x over raw (i64, f64) rows ({} bytes)", encoded.len());
    }

    #[test]
    fn decoded_extents_include_all_compressed_columns() {
        let block = TimeSeriesBlock::from_columns(vec![1], vec![
            ("value".into(), TimeSeriesColumn::from_bytes(&[vec![1; 65536]]).unwrap()),
            ("label".into(), TimeSeriesColumn::from_bytes(&[vec![2; 1024]]).unwrap()),
        ]).unwrap();
        let encoded = block.encode().unwrap();
        let extents = TimeSeriesExtents::read(&encoded).unwrap();
        let payload = extents.payload_bytes();
        let (decoded, declared) = extents.decode_within(Ok).unwrap();
        assert_eq!(decoded, block);
        assert!(extents.decode_within(|_| Err::<(), _>(invalid("refused"))).is_err(), "a refused charge decodes nothing");
        assert!(extents.has_columns(&[("value", TimeSeriesValueType::Bytes), ("label", TimeSeriesValueType::Bytes)]));
        assert!(!extents.has_columns(&[("value", TimeSeriesValueType::Bytes)]));
        assert!(!extents.has_columns(&[("value", TimeSeriesValueType::Bytes), ("label", TimeSeriesValueType::Utf8)]));
        assert_eq!(payload, 65536 + 3 + 1024 + 2);
        assert!(payload > 3 * encoded.len() as u64);
        assert!(declared as u64 >= decoded.estimated_memory_bytes() as u64 + payload, "both copies are counted");
    }

    #[test]
    fn a_header_that_disagrees_with_its_timestamps_is_refused() {
        let bytes = block_of(vec![10, 20, 30, 40, 50], TimeSeriesColumn::Float64(vec![1.0, f64::NAN, -0.0, 4.0, 5.0])).encode().unwrap();
        let mut lying = bytes.clone();
        lying[24..32].copy_from_slice(&60i64.to_le_bytes());
        assert!(TimeSeriesBlock::decode(&lying).is_err());
        let empty = block_of(Vec::new(), TimeSeriesColumn::Float64(Vec::new())).encode().unwrap();
        assert!(block_frame::read_header(&mut empty.as_slice()).is_ok());
        let mut shifted = empty.clone();
        shifted[16] = 1;
        assert!(block_frame::read_header(&mut shifted.as_slice()).is_err());
    }

    #[test]
    fn extreme_i64_timestamp_bounds_round_trip_without_overflow() {
        let ts = vec![i64::MIN, -1_000_000, 0, 1_000_000, i64::MAX];
        let block = block_of(ts.clone(), TimeSeriesColumn::Int64(ts));
        let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
        assert_eq!(decoded, block);
    }
}
