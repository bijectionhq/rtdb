//! What an entity history stores of its own parts: the root that a catalog record holds, and the directory of its ranges.
//!
//! A directory is a magic, the digest of the trie that owns it, a count and one entry of 88 bytes for each range. [`check`]
//! reads it whole and accepts it only where its ranges tile the object ([`tiling`](super::tiling)), so an entry that
//! [`HistoryRange::at`] reads afterwards is one of those ranges. A root names a directory that ends its object.
//! `verification/verus/history_directory` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_storage_encoding::id::Iid;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

use super::tiling::{Span, Tiling};
#[cfg(verus_keep_ghost)]
use super::tiling::{end_of, tiles, tiles_at};
use crate::iid_native;
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::{bytes32, number32, numbers_have_one_form, taken};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const HEADER_BYTES: usize = 44;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ENTRY_BYTES: usize = 88;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ROWS_PER_RANGE: usize = 2048;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_ROOT_BYTES: usize = 4194304;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_RANGE_BYTES: usize = 16777216;

/// The place and the digest of a directory, as the catalog records them.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy))]
pub struct HistoryRoot { pub offset: u64, pub length: u32, pub(super) digest: [u8; 32] }

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy))]
pub struct HistoryRange {
    pub first: Iid,
    pub last: Iid,
    pub page: u32,
    pub first_row: u32,
    pub rows: u32,
    pub(super) offset: u64,
    pub(super) length: u32,
    pub(super) digest: [u8; 32],
}

/// Why bytes are no root or no directory of an object.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsound {
    RootLength,
    RootPlace,
    /// Another magic or another owner.
    Foreign,
    Count,
    /// A range that is too long, whose ids descend, or that does not follow the one before it.
    Misplaced,
    Rows,
    PastEnd,
    /// The ranges end before the object does.
    Short,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn laid_root(root: HistoryRoot) -> Seq<u8> {
    spec_u64_to_le_bytes(root.offset) + bytes32(root.length) + root.digest@
}

impl HistoryRoot {
    /// The bytes that a catalog record holds.
    pub closed spec fn stored(self) -> Seq<u8> { laid_root(self) }

    /// Where the directory starts and ends.
    pub closed spec fn ends(self) -> (int, int) { (self.offset as int, self.offset + self.length) }

    pub(super) proof fn says(self)
        ensures self.stored() == laid_root(self), self.ends() == (self.offset as int, self.offset + self.length),
    {}
}

impl HistoryRange {
    /// Where the rows start and end.
    pub closed spec fn ends(self) -> (int, int) { (self.offset as int, self.offset + self.length) }

    pub(super) proof fn says(self)
        ensures self.ends() == (self.offset as int, self.offset + self.length),
    {}
}

/// The directory has an allowed length and ends an object of `size` bytes.
pub(super) open spec fn placed(root: HistoryRoot, size: int) -> bool {
    HEADER_BYTES <= root.length <= MAX_ROOT_BYTES && root.offset + root.length == size
}

pub(super) open spec fn laid(range: HistoryRange) -> Seq<u8> {
    range.first.0@ + range.last.0@ + bytes32(range.page) + bytes32(range.first_row) + bytes32(range.rows)
        + spec_u64_to_le_bytes(range.offset) + bytes32(range.length) + range.digest@
}

pub(super) open spec fn spanned(range: HistoryRange) -> Span {
    Span {
        page: range.page, first_row: range.first_row, rows: range.rows, offset: range.offset, length: range.length,
    }
}

pub(super) open spec fn place(index: int) -> int { HEADER_BYTES + ENTRY_BYTES * index }

/// What the entry at `at` says of its place.
pub(super) open spec fn span_at(bytes: Seq<u8>, at: int) -> Span {
    Span {
        page: number32(bytes.subrange(at + 32, at + 36)),
        first_row: number32(bytes.subrange(at + 36, at + 40)),
        rows: number32(bytes.subrange(at + 40, at + 44)),
        offset: spec_u64_from_le_bytes(bytes.subrange(at + 44, at + 52)),
        length: number32(bytes.subrange(at + 52, at + 56)),
    }
}

/// `range` is what the entry at `at` says.
pub(super) open spec fn stands_at(range: HistoryRange, bytes: Seq<u8>, at: int) -> bool {
    &&& range.first.0@ == bytes.subrange(at, at + 16)
    &&& range.last.0@ == bytes.subrange(at + 16, at + 32)
    &&& spanned(range) == span_at(bytes, at)
    &&& range.digest@ == bytes.subrange(at + 56, at + 88)
}

/// The entry at `at` is within the limits of a range, and its ids do not descend.
pub(super) open spec fn bounded(bytes: Seq<u8>, at: int) -> bool {
    &&& !lex::before(bytes.subrange(at + 16, at + 32), bytes.subrange(at, at + 16))
    &&& span_at(bytes, at).rows <= ROWS_PER_RANGE
    &&& span_at(bytes, at).length <= MAX_RANGE_BYTES
}

pub(super) open spec fn spans(bytes: Seq<u8>, count: int) -> Seq<Span> {
    Seq::new(count as nat, |i: int| span_at(bytes, place(i)))
}

pub(super) open spec fn counted(bytes: Seq<u8>) -> int { number32(bytes.subrange(40, 44)) as int }

/// `bytes` are the directory of `owner` for an object whose ranges end at `limit`.
pub(super) open spec fn sound(bytes: Seq<u8>, magic: Seq<u8>, owner: Seq<u8>, limit: int) -> bool {
    &&& bytes.len() >= HEADER_BYTES
    &&& bytes.subrange(0, 8) == magic && bytes.subrange(8, 40) == owner
    &&& bytes.len() == place(counted(bytes))
    &&& forall|i: int| 0 <= i < counted(bytes) ==> bounded(bytes, #[trigger] place(i))
    &&& tiles(spans(bytes, counted(bytes)), limit)
    &&& end_of(spans(bytes, counted(bytes))) == limit
}

/// The field of `width` bytes at `from`.
proof fn field_at(input: Seq<u8>, from: int, width: int)
    requires 0 <= from <= input.len(), 0 <= width,
    ensures
        from + width <= input.len() ==>
            taken(input.skip(from), width) == Some((input.subrange(from, from + width), input.skip(from + width))),
        from + width > input.len() ==> taken(input.skip(from), width) is None,
{
    if from + width <= input.len() {
        assert(input.skip(from).take(width) =~= input.subrange(from, from + width));
        assert(input.skip(from).skip(width) =~= input.skip(from + width));
    }
}

/// An entry says the same whether it is read from the whole or from where it begins.
proof fn an_entry_moves(range: HistoryRange, bytes: Seq<u8>, at: int)
    requires 0 <= at, at + ENTRY_BYTES <= bytes.len(), stands_at(range, bytes.skip(at), 0),
    ensures stands_at(range, bytes, at),
{
    let rest = bytes.skip(at);
    assert(rest.subrange(0, 16) =~= bytes.subrange(at, at + 16));
    assert(rest.subrange(16, 32) =~= bytes.subrange(at + 16, at + 32));
    assert(rest.subrange(32, 36) =~= bytes.subrange(at + 32, at + 36));
    assert(rest.subrange(36, 40) =~= bytes.subrange(at + 36, at + 40));
    assert(rest.subrange(40, 44) =~= bytes.subrange(at + 40, at + 44));
    assert(rest.subrange(44, 52) =~= bytes.subrange(at + 44, at + 52));
    assert(rest.subrange(52, 56) =~= bytes.subrange(at + 52, at + 56));
    assert(rest.subrange(56, 88) =~= bytes.subrange(at + 56, at + 88));
}

/// The bytes of a range say what it says.
pub(super) proof fn a_laid_range_stands(range: HistoryRange)
    ensures laid(range).len() == ENTRY_BYTES, stands_at(range, laid(range), 0),
{
    numbers_have_one_form();
    lemma_auto_spec_u64_to_from_le_bytes();
    let bytes = laid(range);
    let (page, first_row, rows) = (bytes32(range.page), bytes32(range.first_row), bytes32(range.rows));
    let (offset, length) = (spec_u64_to_le_bytes(range.offset), bytes32(range.length));
    assert(page.len() == 4 && first_row.len() == 4 && rows.len() == 4 && length.len() == 4 && offset.len() == 8);
    assert(bytes.subrange(0, 16) =~= range.first.0@);
    assert(bytes.subrange(16, 32) =~= range.last.0@);
    assert(bytes.subrange(32, 36) =~= page);
    assert(bytes.subrange(36, 40) =~= first_row);
    assert(bytes.subrange(40, 44) =~= rows);
    assert(bytes.subrange(44, 52) =~= offset);
    assert(bytes.subrange(52, 56) =~= length);
    assert(bytes.subrange(56, 88) =~= range.digest@);
}

/// The fields of a stored root.
pub(super) proof fn a_laid_root_stands(root: HistoryRoot)
    ensures
        laid_root(root).len() == 44,
        spec_u64_from_le_bytes(laid_root(root).subrange(0, 8)) == root.offset,
        number32(laid_root(root).subrange(8, 12)) == root.length,
        laid_root(root).subrange(12, 44) == root.digest@,
{
    numbers_have_one_form();
    lemma_auto_spec_u64_to_from_le_bytes();
    let bytes = laid_root(root);
    assert(spec_u64_to_le_bytes(root.offset).len() == 8 && bytes32(root.length).len() == 4);
    assert(bytes.subrange(0, 8) =~= spec_u64_to_le_bytes(root.offset));
    assert(bytes.subrange(8, 12) =~= bytes32(root.length));
    assert(bytes.subrange(12, 44) =~= root.digest@);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryRoot {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.stored()))]
    pub fn encode(self) -> Vec<u8> {
        let mut out: Vec<u8> = Vec::with_capacity(HEADER_BYTES);
        field::put_u64(&mut out, self.offset);
        field::put_u32(&mut out, self.length);
        field::put(&mut out, &self.digest);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= laid_root(self)); }
        out
    }

    /// The root that `bytes` are for an object of `size` bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(root) ==> placed(root, size as int) && bytes@ == laid_root(root),
        out is Err ==> forall|root: HistoryRoot| placed(root, size as int) ==> bytes@ != #[trigger] laid_root(root),
    ))]
    pub(super) fn read(bytes: &[u8], size: i64) -> Result<Self, Unsound> {
        let mut rest = bytes;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.skip(0) =~= bytes@);
            field_at(bytes@, 0, 8);
            if bytes@.len() >= 8 { field_at(bytes@, 8, 4); }
            if bytes@.len() >= 12 { field_at(bytes@, 12, 32); }
            assert forall|root: HistoryRoot| bytes@ == #[trigger] laid_root(root) implies bytes@.len() == 44
                && spec_u64_from_le_bytes(bytes@.subrange(0, 8)) == root.offset
                && number32(bytes@.subrange(8, 12)) == root.length by {
                a_laid_root_stands(root);
            }
        }
        let offset = match field::u64_le(&mut rest) { Some(offset) => offset, None => return Err(Unsound::RootLength) };
        let length = match field::u32_le(&mut rest) { Some(length) => length, None => return Err(Unsound::RootLength) };
        let digest = match field::array::<32>(&mut rest) { Some(digest) => digest, None => return Err(Unsound::RootLength) };
        if rest.len() != 0 { return Err(Unsound::RootLength); }
        if (length as usize) < HEADER_BYTES || length as usize > MAX_ROOT_BYTES || size < 0 || offset > size as u64
            || size as u64 - offset != length as u64
        {
            return Err(Unsound::RootPlace);
        }
        let root = Self { offset, length, digest };
        #[cfg(verus_keep_ghost)]
        proof! {
            numbers_have_one_form();
            lemma_auto_spec_u64_to_from_le_bytes();
            assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(bytes@.subrange(0, 8))) == bytes@.subrange(0, 8));
            assert(spec_u64_to_le_bytes(offset) == bytes@.subrange(0, 8));
            assert(bytes32(length) == bytes@.subrange(8, 12));
            assert(bytes@ =~= laid_root(root));
        }
        Ok(root)
    }

    /// Where the directory lies. [`Self::read`] refuses a root whose end is no `u64`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ends().1 <= u64::MAX,
        ensures out.start == self.ends().0, out.end == self.ends().1,
    ))]
    pub fn range(self) -> Range<u64> { self.offset..self.offset + self.length as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + laid(*self)))]
    pub(super) fn put(&self, out: &mut Vec<u8>) {
        field::put(out, &self.first.0);
        field::put(out, &self.last.0);
        field::put_u32(out, self.page);
        field::put_u32(out, self.first_row);
        field::put_u32(out, self.rows);
        field::put_u64(out, self.offset);
        field::put_u32(out, self.length);
        field::put(out, &self.digest);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= old(out)@ + laid(*self)); }
    }

    /// The next entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(range) ==> (*old(entry))@.len() >= ENTRY_BYTES && stands_at(range, (*old(entry))@, 0)
            && (*final(entry))@ == (*old(entry))@.skip(ENTRY_BYTES as int),
        out is None ==> (*old(entry))@.len() < ENTRY_BYTES,
    ))]
    pub(super) fn take(entry: &mut &[u8]) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            let input = (*entry)@;
            assert(input.skip(0) =~= input);
            field_at(input, 0, 16);
            if input.len() >= 16 { field_at(input, 16, 16); }
            if input.len() >= 32 { field_at(input, 32, 4); }
            if input.len() >= 36 { field_at(input, 36, 4); }
            if input.len() >= 40 { field_at(input, 40, 4); }
            if input.len() >= 44 { field_at(input, 44, 8); }
            if input.len() >= 52 { field_at(input, 52, 4); }
            if input.len() >= 56 { field_at(input, 56, 32); }
        }
        let first = Iid(field::array::<16>(entry)?);
        let last = Iid(field::array::<16>(entry)?);
        let page = field::u32_le(entry)?;
        let first_row = field::u32_le(entry)?;
        let rows = field::u32_le(entry)?;
        let offset = field::u64_le(entry)?;
        let length = field::u32_le(entry)?;
        let digest = field::array::<32>(entry)?;
        Some(Self { first, last, page, first_row, rows, offset, length, digest })
    }

    /// The entry of the range `index` of a directory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> place(index as int) + ENTRY_BYTES <= directory@.len(),
        out matches Some(range) ==> stands_at(range, directory@, place(index as int)),
    ))]
    pub(super) fn at(directory: &[u8], index: usize) -> Option<Self> {
        if index >= directory.len() { return None; }
        let before = index.checked_mul(ENTRY_BYTES)?.checked_add(HEADER_BYTES)?;
        let mut rest = directory;
        field::take(&mut rest, before)?;
        let range = Self::take(&mut rest)?;
        #[cfg(verus_keep_ghost)]
        proof! { an_entry_moves(range, directory@, before as int); }
        Some(range)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spanned(*self)))]
    pub(super) fn span(&self) -> Span {
        Span { page: self.page, first_row: self.first_row, rows: self.rows, offset: self.offset, length: self.length }
    }

    /// Where the rows lie. [`check`] refuses a range whose end is no `u64`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ends().1 <= u64::MAX,
        ensures out.start == self.ends().0, out.end == self.ends().1,
    ))]
    pub fn range(self) -> Range<u64> { self.offset..self.offset + self.length as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same<const N: usize>(a: &[u8; N], b: &[u8; N]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= N, forall|i: int| 0 <= i < at ==> a@[i] == b@[i],
        decreases N - at,
    ))]
    while at < N {
        if a[at] != b[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

/// How many ranges the directory of `owner` has, where they tile an object that has `limit` bytes before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> sound(bytes@, magic@, owner@, limit as int),
    out matches Ok(count) ==> count == counted(bytes@),
))]
pub(super) fn check(bytes: &[u8], magic: &[u8; 8], owner: &[u8; 32], limit: u64) -> Result<usize, Unsound> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.skip(0) =~= bytes@);
        field_at(bytes@, 0, 8);
        if bytes@.len() >= 8 { field_at(bytes@, 8, 32); }
        if bytes@.len() >= 40 { field_at(bytes@, 40, 4); }
    }
    let mut rest = bytes;
    match field::array::<8>(&mut rest) {
        Some(stated) => if !same(&stated, magic) { return Err(Unsound::Foreign); },
        None => return Err(Unsound::Foreign),
    }
    match field::array::<32>(&mut rest) {
        Some(stated) => if !same(&stated, owner) { return Err(Unsound::Foreign); },
        None => return Err(Unsound::Foreign),
    }
    let count = match field::u32_le(&mut rest) { Some(count) => count as usize, None => return Err(Unsound::Count) };
    if rest.len() % ENTRY_BYTES != 0 || rest.len() / ENTRY_BYTES != count { return Err(Unsound::Count); }
    let mut tiling = Tiling::new();
    let mut index = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans(bytes@, 0) =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= count, count == counted(bytes@), bytes@.len() == place(count as int),
            bytes@.subrange(0, 8) == magic@, bytes@.subrange(8, 40) == owner@,
            rest@ == bytes@.skip(place(index as int)),
            forall|i: int| 0 <= i < index ==> bounded(bytes@, #[trigger] place(i)),
            tiling.holds(spans(bytes@, index as int), limit as int),
        decreases count - index,
    ))]
    while index < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = place(index as int);
            let ghost before = spans(bytes@, index as int);
            let ghost all = spans(bytes@, count as int);
        }
        let range = match HistoryRange::take(&mut rest) { Some(range) => range, None => return Err(Unsound::Count) };
        #[cfg(verus_keep_ghost)]
        proof! {
            an_entry_moves(range, bytes@, at);
            assert(rest@ =~= bytes@.skip(place(index + 1)));
            assert(all.take(index as int) =~= before);
            assert(all[index as int] == spanned(range));
            assert(spans(bytes@, index + 1) =~= before.push(spanned(range)));
            if tiles(all, limit as int) { tiles_at(all, limit as int, index as int); }
        }
        if iid_native::before(&range.last.0, &range.first.0) || range.rows as usize > ROWS_PER_RANGE
            || range.length as usize > MAX_RANGE_BYTES
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!bounded(bytes@, place(index as int))); }
            return Err(Unsound::Misplaced);
        }
        match tiling.accept(&range.span(), limit) {
            Ok(()) => {}
            Err(super::tiling::Fault::Misplaced) => return Err(Unsound::Misplaced),
            Err(super::tiling::Fault::Rows) => return Err(Unsound::Rows),
            Err(super::tiling::Fault::PastEnd) => return Err(Unsound::PastEnd),
        }
        index += 1;
    }
    if !tiling.reaches(limit) { return Err(Unsound::Short); }
    #[cfg(verus_keep_ghost)]
    proof! { tiling.accepted(spans(bytes@, count as int), limit as int); }
    Ok(count)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unsound {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::RootLength => "Entity history root has the wrong length"@,
        Self::RootPlace => "Entity history root lies outside its object"@,
        Self::Foreign => "Entity history directory belongs to another primary trie"@,
        Self::Count => "Entity history directory has an invalid entry count"@,
        Self::Misplaced => "Entity history directory has an invalid page range"@,
        Self::Rows => "Entity history row offset overflow"@,
        Self::PastEnd => "Entity history range extends beyond its directory"@,
        Self::Short => "Entity history directory omits object ranges"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::RootLength => "Entity history root has the wrong length",
            Self::RootPlace => "Entity history root lies outside its object",
            Self::Foreign => "Entity history directory belongs to another primary trie",
            Self::Count => "Entity history directory has an invalid entry count",
            Self::Misplaced => "Entity history directory has an invalid page range",
            Self::Rows => "Entity history row offset overflow",
            Self::PastEnd => "Entity history range extends beyond its directory",
            Self::Short => "Entity history directory omits object ranges",
        }
    }
}
