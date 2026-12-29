//! One column of a series block in memory, and the bytes that it is stored as.
//!
//! A column is written as the values of its type, and its type and its rows are enough to read it back: what
//! [`read_plain`] gives for the bytes of [`TimeSeriesColumn::write_plain`] is the column that was written
//! ([`stored_columns_read_back`]). The pages of a float column belong to [`crate::alp`].

#![allow(unexpected_cfgs)]

use super::{
    TimeSeriesValueType,
    column_store::{write_cells, write_integers, word_bytes},
    column_values::{self, read_bits, read_cells, read_integers},
};
use rtdb_scalar::packed_bits::PackedBits;
use crate::packed_cells::PackedCells;
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    super::{
        column_store::{cells_read_back, integers_read_back},
        column_values::{cells_in, ends_in, integers_in, words_in},
    },
    crate::packed_cells::{cells_of, cuts},
    rtdb_scalar::{varint, word_bits::{bit, needed}},
    vstd::{prelude::*, utf8::{encode_utf8, is_char_boundary}},
};

/// Text cells laid one after another. The offsets part `text` between characters, so each cell is text too.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TextCells {
    pub(super) offsets: Vec<u32>,
    pub(super) text: String,
}

/// Contiguous typed columnar payload for one measurement column in a [`super::TimeSeriesBlock`].
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TimeSeriesColumn {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Bytes(PackedCells),
    Utf8(TextCells),
    Bool(PackedBits),
}

/// The values of a stored column. Those of a float column are still to be read, and text is not yet known to be text.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Plain {
    Integers(Vec<i64>),
    Floats,
    Cells(PackedCells),
    Bits(PackedBits),
}

/// Why bytes are not the values of a column of this type and these rows.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unread {
    /// There are fewer bytes than rows, and each row takes one.
    Short,
    Values(column_values::Misread),
    Bits,
    Trailing,
}

#[cfg(verus_keep_ghost)]
verus! {

impl TextCells {
    pub closed spec fn cells(self) -> Seq<Seq<u8>> { cells_of(self.offsets@, encode_utf8(self.text@)) }

    pub closed spec fn well(self) -> bool {
        cuts(self.offsets@) && self.offsets@.last() == encode_utf8(self.text@).len()
    }
}

impl TimeSeriesColumn {
    pub open spec fn well(self) -> bool {
        match self {
            Self::Int64(_) | Self::Float64(_) => true,
            Self::Bytes(cells) => cells.well(),
            Self::Utf8(cells) => cells.well(),
            Self::Bool(bits) => bits.well(),
        }
    }

    pub open spec fn kind(self) -> TimeSeriesValueType {
        match self {
            Self::Int64(_) => TimeSeriesValueType::Int64,
            Self::Float64(_) => TimeSeriesValueType::Float64,
            Self::Bytes(_) => TimeSeriesValueType::Bytes,
            Self::Utf8(_) => TimeSeriesValueType::Utf8,
            Self::Bool(_) => TimeSeriesValueType::Bool,
        }
    }

    pub open spec fn rows(self) -> int {
        match self {
            Self::Int64(values) => values@.len() as int,
            Self::Float64(values) => values@.len() as int,
            Self::Bytes(cells) => cells.cells().len() as int,
            Self::Utf8(cells) => cells.cells().len() as int,
            Self::Bool(bits) => bits.size(),
        }
    }

    /// Whether the readers find this column, and nothing more, in `stored`.
    pub(super) open spec fn stands_in(self, stored: Seq<u8>) -> bool {
        match self {
            Self::Int64(values) => integers_in(stored, values@.len(), 0) == Some((values@, Seq::<u8>::empty())),
            Self::Float64(_) => false,
            Self::Bytes(cells) => cells_in(stored, cells.cells().len()) == Some(cells.cells()),
            Self::Utf8(cells) => cells_in(stored, cells.cells().len()) == Some(cells.cells()),
            Self::Bool(bits) => stored.len() == 8 * needed(bits.size()) && words_in(stored) == bits.packed(),
        }
    }

    /// Whether `read` has the values of this column.
    pub(super) open spec fn same_values(self, read: Plain) -> bool {
        match (self, read) {
            (Self::Int64(values), Plain::Integers(again)) => again@ == values@,
            (Self::Bytes(cells), Plain::Cells(again)) => again.well() && again.cells() == cells.cells(),
            (Self::Utf8(cells), Plain::Cells(again)) => again.well() && again.cells() == cells.cells(),
            (Self::Bool(bits), Plain::Bits(again)) => again.well() && again.size() == bits.size()
                && forall|at: int| 0 <= at < bits.size() ==> #[trigger] again.bits()[at] == bits.bits()[at],
            _ => false,
        }
    }
}

/// What a reader makes of `input` as `rows` values of the type `kind`: these values, or a refusal where there are none.
pub(super) open spec fn read_as(kind: TimeSeriesValueType, rows: usize, input: Seq<u8>, out: Result<Plain, Unread>) -> bool {
    match kind {
        TimeSeriesValueType::Int64 => match integers_in(input, rows as nat, 0) {
            Some((values, rest)) => if rest.len() == 0 {
                match out { Ok(Plain::Integers(read)) => read@ == values, _ => false }
            } else {
                out is Err
            },
            None => out is Err,
        },
        TimeSeriesValueType::Float64 => match out { Ok(Plain::Floats) => true, _ => false },
        TimeSeriesValueType::Bytes | TimeSeriesValueType::Utf8 => match cells_in(input, rows as nat) {
            Some(cells) => match out { Ok(Plain::Cells(read)) => read.well() && read.cells() == cells, _ => false },
            None => out is Err,
        },
        TimeSeriesValueType::Bool => if input.len() == 8 * needed(rows as int) {
            match out {
                Ok(Plain::Bits(read)) => read.well() && read.size() == rows
                    && forall|at: int| 0 <= at < rows ==> #[trigger] read.bits()[at] == bit(words_in(input), at),
                _ => false,
            }
        } else {
            out is Err
        },
    }
}

/// A column is read back from the bytes that it is stored as, by its type and its rows.
pub(super) proof fn stored_columns_read_back(
    column: TimeSeriesColumn, rows: usize, stored: Seq<u8>, out: Result<Plain, Unread>,
)
    requires
        column.well(), column.rows() == rows, column.stands_in(stored), read_as(column.kind(), rows, stored, out),
    ensures
        out matches Ok(read) && column.same_values(read),
{
    if let TimeSeriesColumn::Bool(bits) = column { bits.its_bits_stand_in_its_words(); }
}

/// Every row takes a byte, so fewer bytes than rows are no column.
proof fn each_row_takes_a_byte(input: Seq<u8>, rows: nat, before: i64, start: u32)
    ensures
        integers_in(input, rows, before) is Some ==> rows <= input.len(),
        ends_in(input, rows, start) is Some ==> rows <= input.len(),
    decreases rows,
{
    reveal(integers_in);
    reveal(ends_in);
    if rows > 0 {
        let left = (rows - 1) as nat;
        varint::canonical_u128(input, u128::MAX);
        varint::canonical(input, u64::MAX);
        if let Ok((code, rest)) = varint::parse_u128(input, u128::MAX) {
            assert(varint::bytes_u128(code).len() >= 1);
            if let Some(value) = super::int_step::followed(before, code) { each_row_takes_a_byte(rest, left, value, start); }
        }
        if let Ok((length, rest)) = varint::parse(input, u64::MAX) {
            varint::width(length);
            if start + length <= u32::MAX { each_row_takes_a_byte(rest, left, before, (start + length) as u32); }
        }
    }
}

}

/// Whether every offset parts `text` between two characters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> forall|at: int| 0 <= at < offsets@.len() ==> is_char_boundary(encode_utf8(text@), #[trigger] offsets@[at] as int),
))]
pub(super) fn parts_text(text: &str, offsets: &[u32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= offsets@.len(),
            forall|i: int| 0 <= i < at ==> is_char_boundary(encode_utf8(text@), #[trigger] offsets@[i] as int),
        decreases offsets@.len() - at,
    ))]
    while at < offsets.len() {
        if !text.is_char_boundary(offsets[at] as usize) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TextCells {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.cells().len()))]
    pub fn len(&self) -> usize { self.offsets.len().saturating_sub(1) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == (self.cells().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.len() == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimeSeriesColumn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.kind()))]
    pub fn value_type(&self) -> TimeSeriesValueType {
        match self {
            Self::Int64(_) => TimeSeriesValueType::Int64,
            Self::Float64(_) => TimeSeriesValueType::Float64,
            Self::Bytes(_) => TimeSeriesValueType::Bytes,
            Self::Utf8(_) => TimeSeriesValueType::Utf8,
            Self::Bool(_) => TimeSeriesValueType::Bool,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.rows()))]
    pub fn len(&self) -> usize {
        match self {
            Self::Int64(values) => values.len(),
            Self::Float64(values) => values.len(),
            Self::Bytes(cells) => cells.len(),
            Self::Utf8(cells) => cells.len(),
            Self::Bool(bits) => bits.len(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == (self.rows() == 0)))]
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Writes the values behind what `out` holds. `false`, and nothing is written, for floats.
    #[cfg_attr(verus_keep_ghost, verus_spec(done =>
        requires self.well(),
        ensures
            done == !(*self is Float64),
            !done ==> final(out)@ == old(out)@,
            done ==> final(out)@.take(old(out)@.len() as int) == old(out)@
                && self.stands_in(final(out)@.skip(old(out)@.len() as int)),
    ))]
    pub(super) fn write_plain(&self, out: &mut Vec<u8>) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        match self {
            Self::Int64(values) => {
                write_integers(out, values.as_slice());
                #[cfg(verus_keep_ghost)]
                proof! {
                    let stored = super::column_store::written_integers(values@, 0);
                    integers_read_back(values@, 0, Seq::empty());
                    assert(stored + Seq::<u8>::empty() =~= stored);
                    assert(out@.skip(held.len() as int) =~= stored);
                }
            }
            Self::Float64(_) => return false,
            Self::Bytes(cells) => {
                #[cfg(verus_keep_ghost)]
                proof! { cells.its_cells_are_cut_from_its_bytes(); }
                write_cells(out, cells.offsets(), cells.data());
                #[cfg(verus_keep_ghost)]
                proof! {
                    let offsets = cells.ends();
                    let stored = super::column_store::written_lengths(offsets) + cells.bytes();
                    cells_read_back(offsets, cells.bytes());
                    assert(out@.skip(held.len() as int) =~= stored);
                }
            }
            Self::Utf8(cells) => {
                write_cells(out, cells.offsets.as_slice(), cells.text.as_str().as_bytes());
                #[cfg(verus_keep_ghost)]
                proof! {
                    let data = encode_utf8(cells.text@);
                    let stored = super::column_store::written_lengths(cells.offsets@) + data;
                    cells_read_back(cells.offsets@, data);
                    assert(out@.skip(held.len() as int) =~= stored);
                }
            }
            Self::Bool(bits) => {
                let stored = word_bytes(bits.words());
                field::put(out, stored.as_slice());
                #[cfg(verus_keep_ghost)]
                proof! {
                    bits.its_words_are_the_one_form();
                    assert(out@.skip(held.len() as int) =~= stored@);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@.take(held.len() as int) =~= held); }
        true
    }
}

/// The `rows` values of the type `kind` that `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures read_as(kind, rows, input@, out)))]
pub(super) fn read_plain(kind: TimeSeriesValueType, rows: usize, input: &[u8]) -> Result<Plain, Unread> {
    match kind {
        TimeSeriesValueType::Float64 => Ok(Plain::Floats),
        TimeSeriesValueType::Bool => match read_bits(input, rows) {
            Some(bits) => Ok(Plain::Bits(bits)),
            None => Err(Unread::Bits),
        },
        // A value or a length takes at least one byte. A reader that knows it reserves no more rows than there are bytes.
        TimeSeriesValueType::Int64 => {
            #[cfg(verus_keep_ghost)]
            proof! { each_row_takes_a_byte(input@, rows as nat, 0, 0); }
            if rows > input.len() { return Err(Unread::Short); }
            let mut rest = input;
            match read_integers(&mut rest, rows) {
                Ok(values) => if rest.len() == 0 { Ok(Plain::Integers(values)) } else { Err(Unread::Trailing) },
                Err(why) => Err(Unread::Values(why)),
            }
        }
        TimeSeriesValueType::Bytes | TimeSeriesValueType::Utf8 => {
            #[cfg(verus_keep_ghost)]
            proof! { each_row_takes_a_byte(input@, rows as nat, 0, 0); }
            if rows > input.len() { return Err(Unread::Short); }
            match read_cells(input, rows) {
                Ok(cells) => Ok(Plain::Cells(cells)),
                Err(why) => Err(Unread::Values(why)),
            }
        }
    }
}
