//! Where the column chunks of a Parquet file may lie, and how its bytes are cut into chunks of a page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the metadata of a Parquet file names no layout.
#[derive(Clone, Copy)]
pub(super) enum Fault {
    NoColumns,
    TooManyColumns,
    /// The column chunk lies in another file.
    External,
    NegativeData,
    NegativeDictionary,
    DictionaryAfterData,
    NegativeSize,
    Overflow,
    /// The column chunk covers the magic that opens the file, or its footer.
    OutsideData,
    ColumnsOverlap,
    GroupsOverlap,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first byte of a column chunk: its dictionary page, or its first data page where it has none.
pub(super) open spec fn first_byte(data: i64, dictionary: Option<i64>) -> int {
    match dictionary {
        Some(dictionary) => dictionary as int,
        None => data as int,
    }
}

/// The offsets of the pages are no negative numbers, and a dictionary does not follow its data.
pub(super) open spec fn ordered(data: i64, dictionary: Option<i64>) -> bool {
    0 <= data && 0 <= first_byte(data, dictionary) <= data
}

/// The bytes from `start` to `end` lie after the opening magic and before the footer.
pub(super) open spec fn lies_in_data(start: int, end: int, footer: int) -> bool {
    4 <= start && end <= footer
}

pub(super) open spec fn between(from: int, to: int) -> int {
    if from < to { to - from } else { 0 }
}

}

/// A row group has a column, and a `u16` numbers each one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> 0 < columns <= 65_535,
        out matches Err(fault) ==> (fault is NoColumns <==> columns == 0),
        out matches Err(fault) ==> (fault is TooManyColumns <==> columns > 65_535),
))]
pub(super) fn columns_fit(columns: usize) -> Result<(), Fault> {
    if columns == 0 {
        Err(Fault::NoColumns)
    } else if columns > 65_535 {
        Err(Fault::TooManyColumns)
    } else {
        Ok(())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> ordered(data, dictionary),
        out matches Ok(start) ==> start == first_byte(data, dictionary),
        out matches Err(fault) ==> (fault is NegativeData <==> data < 0),
        out matches Err(fault) ==> (fault is DictionaryAfterData <==> 0 <= data < first_byte(data, dictionary)),
        out matches Err(fault) ==> (fault is NegativeDictionary <==> 0 <= data && first_byte(data, dictionary) < 0),
))]
pub(super) fn chunk_start(data: i64, dictionary: Option<i64>) -> Result<u64, Fault> {
    if data < 0 {
        return Err(Fault::NegativeData);
    }
    match dictionary {
        None => Ok(data as u64),
        Some(first) => {
            if first < 0 {
                Err(Fault::NegativeDictionary)
            } else if first > data {
                Err(Fault::DictionaryAfterData)
            } else {
                Ok(first as u64)
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> 0 <= compressed && start + compressed <= u64::MAX,
        out matches Ok(end) ==> end == start + compressed,
        out matches Err(fault) ==> (fault is NegativeSize <==> compressed < 0),
        out matches Err(fault) ==> (fault is Overflow <==> compressed >= 0),
))]
pub(super) fn chunk_end(start: u64, compressed: i64) -> Result<u64, Fault> {
    if compressed < 0 {
        return Err(Fault::NegativeSize);
    }
    let bytes = compressed as u64;
    if bytes > u64::MAX - start { Err(Fault::Overflow) } else { Ok(start + bytes) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lies_in_data(start as int, end as int, footer as int),
))]
pub(super) fn in_data(start: u64, end: u64, footer: u64) -> bool {
    start >= 4 && end <= footer
}

/// The first byte of a column chunk and the byte after its last one. `external` says that it names another file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> !external && ordered(data, dictionary) && 0 <= compressed
            && lies_in_data(first_byte(data, dictionary), first_byte(data, dictionary) + compressed, footer as int),
        out matches Ok(span) ==> span.0 == first_byte(data, dictionary) && span.1 == span.0 + compressed,
))]
pub(super) fn chunk_span(external: bool, data: i64, dictionary: Option<i64>, compressed: i64, footer: u64)
    -> Result<(u64, u64), Fault>
{
    if external {
        return Err(Fault::External);
    }
    let start = match chunk_start(data, dictionary) {
        Ok(start) => start,
        Err(fault) => return Err(fault),
    };
    let end = match chunk_end(start, compressed) {
        Ok(end) => end,
        Err(fault) => return Err(fault),
    };
    if in_data(start, end, footer) { Ok((start, end)) } else { Err(Fault::OutsideData) }
}

/// The end of a span, where it starts no earlier than the one before it ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if before <= start { Some(end) } else { None },
))]
pub(super) fn next_end(before: u64, start: u64, end: u64) -> Option<u64> {
    if start < before { None } else { Some(end) }
}

/// The bytes from `from` to `to`, none where `to` is no later.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == between(from as int, to as int),
))]
pub(super) fn gap(from: u64, to: u64) -> u64 {
    if from < to { to - from } else { 0 }
}

/// Where the page of a row group ends: at the next row group, so that the bytes between the two stay with the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next matches Some(start) ==> out == start,
        next is None ==> out == end,
))]
pub(super) fn page_end(next: Option<u64>, end: u64) -> u64 {
    match next {
        Some(start) => start,
        None => end,
    }
}

/// The length of the next chunk of `left` bytes, and the bytes behind it. A `u32` holds the length of a chunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> left == 0,
        out matches Some(cut) ==> cut.0 > 0 && cut.0 + cut.1 == left,
        out matches Some(cut) ==> (cut.1 > 0 ==> cut.0 == u32::MAX),
))]
pub(super) fn next_chunk(left: u64) -> Option<(u32, u64)> {
    if left == 0 {
        None
    } else if left <= u32::MAX as u64 {
        Some((left as u32, 0))
    } else {
        Some((u32::MAX, left - u32::MAX as u64))
    }
}

/// Where the last eight bytes of a file start, if the file holds two magics and the length of a footer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> length >= 12,
        out matches Some(at) ==> at + 8 == length,
))]
pub(super) fn tail_at(length: u64) -> Option<u64> {
    if length < 12 { None } else { Some(length - 8) }
}
