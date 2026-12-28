//! The bytes of an overlay, as the key of a page view carries them.
//!
//! One byte names the encoding. Then come the keys of the patches, each behind its length, and the overlaid pages, each
//! with the patch that it is read from. Every number is little-endian. The pages ascend, and each patch stands there once,
//! in the order in which the pages first name them. So one overlay has one form, and two keys never name the same view of
//! a unit. `verification/verus/view_overlay` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use {rtdb_storage_encoding::{byte_reader::{Misread, Reader}, field}, rtdb_value::lex_native::compare};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::big_endian::heads,
    rtdb_storage_encoding::{
            byte_reader::{begins16, begins32},
            field::{bytes16, bytes32, joined, numbers_have_one_form, one_more_entry},
    },
    vstd::prelude::*,
};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ENCODING: u8 = 1;

/// Page `page` of the unit is read from page `patch_page` of the patch number `patch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Entry {
    pub page: u32,
    pub patch: u16,
    pub patch_page: u32,
}

/// The keys of the patches and the pages that are read from them.
pub(super) struct Overlay<'a> {
    pub patches: Vec<&'a [u8]>,
    pub entries: Vec<Entry>,
}

/// Why bytes are no overlay.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsound {
    Encoding,
    Truncated,
    Trailing,
    /// The key of one patch stands there twice.
    Repeated,
    /// A page comes twice.
    Twice,
    /// A page comes after a later one.
    Pages,
    /// A page names a patch that is not there.
    Unnamed,
    /// A patch stands before one that a page names earlier.
    Patches,
    /// No page names a patch.
    Unused,
}

/// What an overlay has more of than its encoding counts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Excess {
    Patches,
    Key,
    Pages,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn texts(patches: Seq<&[u8]>) -> Seq<Seq<u8>> { Seq::new(patches.len(), |i: int| patches[i]@) }

/// A key behind its length.
pub(super) open spec fn named(key: Seq<u8>) -> Seq<u8> { bytes16(key.len() as u16) + key }

pub(super) open spec fn entry_bytes(entry: Entry) -> Seq<u8> {
    bytes32(entry.page) + (bytes16(entry.patch) + bytes32(entry.patch_page))
}

pub(super) open spec fn keys_written(keys: Seq<Seq<u8>>) -> Seq<u8> {
    joined(Seq::new(keys.len(), |i: int| named(keys[i])))
}

pub(super) open spec fn entries_written(entries: Seq<Entry>) -> Seq<u8> {
    joined(Seq::new(entries.len(), |i: int| entry_bytes(entries[i])))
}

/// The stored form of an overlay.
pub(super) open spec fn written(keys: Seq<Seq<u8>>, entries: Seq<Entry>) -> Seq<u8> {
    seq![ENCODING] + (bytes16(keys.len() as u16) + keys_written(keys))
        + (bytes32(entries.len() as u32) + entries_written(entries))
}

/// Whether the encoding counts so many keys and pages, and such keys.
pub(super) open spec fn counted(keys: Seq<Seq<u8>>, entries: Seq<Entry>) -> bool {
    &&& keys.len() <= u16::MAX
    &&& entries.len() <= u32::MAX
    &&& forall|i: int| 0 <= i < keys.len() ==> (#[trigger] keys[i]).len() <= u16::MAX
}

pub(super) open spec fn distinct(keys: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < keys.len() ==> #[trigger] keys[i] != #[trigger] keys[j]
}

pub(super) open spec fn pages_ascend(entries: Seq<Entry>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> (#[trigger] entries[i]).page < (#[trigger] entries[j]).page
}

/// How many patches the entries name, where each new one has the next number. Only [`names_one_more`] and the laws of the
/// area unfold it.
#[verifier::opaque]
pub(super) open spec fn used(entries: Seq<Entry>) -> int
    decreases entries.len(),
{
    if entries.len() == 0 {
        0
    } else {
        let before = used(entries.drop_last());
        if entries.last().patch == before { before + 1 } else { before }
    }
}

/// What one more entry does to the number of named patches.
pub(super) proof fn names_one_more(entries: Seq<Entry>, at: int)
    requires 0 <= at < entries.len(),
    ensures
        used(entries.take(at + 1)) == used(entries.take(at)) + if entries[at].patch == used(entries.take(at)) { 1int } else { 0 },
{
    reveal(used);
    let next = entries.take(at + 1);
    assert(next.drop_last() =~= entries.take(at));
    assert(next.last() == entries[at]);
}

/// Each entry names a patch that one before it names, or the next one.
pub(super) open spec fn first_uses(entries: Seq<Entry>) -> bool {
    forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).patch <= used(entries.take(i))
}

/// The one form of an overlay.
pub(super) open spec fn proper(keys: Seq<Seq<u8>>, entries: Seq<Entry>) -> bool {
    distinct(keys) && pages_ascend(entries) && first_uses(entries) && used(entries) == keys.len()
}

proof fn one_more_key(keys: Seq<Seq<u8>>, next: Seq<u8>)
    ensures keys_written(keys.push(next)) == keys_written(keys) + named(next),
{
    let parts = Seq::new(keys.len(), |i: int| named(keys[i]));
    one_more_entry(parts, named(next));
    assert(Seq::new(keys.push(next).len(), |i: int| named(keys.push(next)[i])) =~= parts.push(named(next)));
}

proof fn one_more_page(entries: Seq<Entry>, next: Entry)
    ensures entries_written(entries.push(next)) == entries_written(entries) + entry_bytes(next),
{
    let parts = Seq::new(entries.len(), |i: int| entry_bytes(entries[i]));
    one_more_entry(parts, entry_bytes(next));
    assert(Seq::new(entries.push(next).len(), |i: int| entry_bytes(entries.push(next)[i])) =~= parts.push(entry_bytes(next)));
}

/// An entry ends where its bytes end, whatever follows, and is known by them.
pub(super) proof fn one_entry(a: Entry, b: Entry, x: Seq<u8>, y: Seq<u8>)
    requires entry_bytes(a) + x == entry_bytes(b) + y,
    ensures a == b, x == y, entry_bytes(a).len() == 10,
{
    numbers_have_one_form();
    let (p, q) = (bytes16(a.patch) + bytes32(a.patch_page), bytes16(b.patch) + bytes32(b.patch_page));
    begins32(a.page, p);
    begins32(b.page, q);
    begins16(a.patch, bytes32(a.patch_page));
    begins16(b.patch, bytes32(b.patch_page));
    begins32(a.patch_page, Seq::empty());
    begins32(b.patch_page, Seq::empty());
    assert(bytes32(a.patch_page) + Seq::<u8>::empty() =~= bytes32(a.patch_page));
    assert(bytes32(b.patch_page) + Seq::<u8>::empty() =~= bytes32(b.patch_page));
    heads(entry_bytes(a), entry_bytes(b), x, y);
    heads(bytes32(a.page), bytes32(b.page), p, q);
    heads(bytes16(a.patch), bytes16(b.patch), bytes32(a.patch_page), bytes32(b.patch_page));
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Entry {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + entry_bytes(self)))]
    pub(super) fn write(self, out: &mut Vec<u8>) {
        field::put_u32(out, self.page);
        field::put_u16(out, self.patch);
        field::put_u32(out, self.patch_page);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= old(out)@ + entry_bytes(self)); }
    }

    /// The next entry. A refusal takes no part of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(entry) ==> old(input).rest() == entry_bytes(entry) + final(input).rest(),
        out matches Err(why) ==> why is Truncated && old(input).rest().len() < 10
            && final(input).rest() == old(input).rest(),
    ))]
    pub(super) fn read(input: &mut Reader<'_>) -> Result<Self, Misread> {
        let mut ahead = *input;
        #[cfg(verus_keep_ghost)]
        proof! { numbers_have_one_form(); }
        let page = ahead.u32_le()?;
        let patch = ahead.u16_le()?;
        let patch_page = ahead.u32_le()?;
        *input = ahead;
        let entry = Self { page, patch, patch_page };
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(input).rest() =~= entry_bytes(entry) + input.rest()); }
        Ok(entry)
    }
}

/// The keys of the patches behind their count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(patches) ==> patches@.len() <= u16::MAX
        && (forall|i: int| 0 <= i < patches@.len() ==> (#[trigger] texts(patches@)[i]).len() <= u16::MAX)
        && old(input).rest() == bytes16(patches@.len() as u16) + keys_written(texts(patches@)) + final(input).rest(),
))]
fn read_patches<'a>(input: &mut Reader<'a>) -> Result<Vec<&'a [u8]>, Misread> {
    let count = input.u16_le()?;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = input.rest(); }
    let mut patches: Vec<&'a [u8]> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { assert(keys_written(texts(patches@)) + input.rest() =~= body); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            patches@.len() <= count,
            forall|i: int| 0 <= i < patches@.len() ==> (#[trigger] texts(patches@)[i]).len() <= u16::MAX,
            keys_written(texts(patches@)) + input.rest() == body,
        decreases count - patches@.len(),
    ))]
    while patches.len() < count as usize {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = texts(patches@);
            let ghost ahead = input.rest();
        }
        let patch = input.prefixed16_le(u16::MAX as usize)?;
        patches.push(patch);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(texts(patches@) =~= before.push(patch@));
            one_more_key(before, patch@);
            assert(keys_written(texts(patches@)) + input.rest() =~= keys_written(before) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(input).rest() =~= bytes16(count) + keys_written(texts(patches@)) + input.rest()); }
    Ok(patches)
}

/// The overlaid pages behind their count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(entries) ==> entries@.len() <= u32::MAX
        && old(input).rest() == bytes32(entries@.len() as u32) + entries_written(entries@) + final(input).rest(),
))]
fn read_entries(input: &mut Reader<'_>) -> Result<Vec<Entry>, Misread> {
    let count = input.u32_le()?;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = input.rest(); }
    let mut entries: Vec<Entry> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { assert(entries_written(entries@) + input.rest() =~= body); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            entries@.len() <= count,
            entries_written(entries@) + input.rest() == body,
        decreases count - entries@.len(),
    ))]
    while entries.len() < count as usize {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = entries@;
            let ghost ahead = input.rest();
        }
        let entry = Entry::read(input)?;
        entries.push(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_page(before, entry);
            assert(entries_written(entries@) + input.rest() =~= entries_written(before) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(input).rest() =~= bytes32(count) + entries_written(entries@) + input.rest()); }
    Ok(entries)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == distinct(texts(patches@))))]
fn all_distinct(patches: &[&[u8]]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost keys = texts(patches@); }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= patches@.len(), keys == texts(patches@),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] keys[i] != #[trigger] keys[j],
        decreases patches@.len() - at,
    ))]
    while at < patches.len() {
        let mut before = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                before <= at < patches@.len(), keys == texts(patches@),
                forall|i: int| 0 <= i < before ==> #[trigger] keys[i] != keys[at as int],
            decreases at - before,
        ))]
        while before < at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(keys[before as int] == patches@[before as int]@ && keys[at as int] == patches@[at as int]@); }
            if matches!(compare(patches[before], patches[at]), Ordering::Equal) { return false; }
            before += 1;
        }
        at += 1;
    }
    true
}

/// Refuses entries that are not in the one order, and `count` patches that they do not name all of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok ==> pages_ascend(entries@) && first_uses(entries@) && used(entries@) == count,
))]
fn in_order(entries: &[Entry], count: usize) -> Result<(), Unsound> {
    let mut named = 0usize;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(used(entries@.take(0)) == 0) by { reveal(used); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= entries@.len(), named <= at, named == used(entries@.take(at as int)),
            forall|i: int| 0 <= i < at ==> (#[trigger] entries@[i]).patch <= used(entries@.take(i)),
            forall|i: int, j: int| 0 <= i < j < at ==> (#[trigger] entries@[i]).page < (#[trigger] entries@[j]).page,
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let entry = entries[at];
        if at > 0 {
            let before = entries[at - 1];
            if entry.page == before.page { return Err(Unsound::Twice); }
            if entry.page < before.page { return Err(Unsound::Pages); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at implies (#[trigger] entries@[i]).page < entry.page by {
                if i < at - 1 { assert(entries@[i].page < entries@[at - 1].page); }
            }
            names_one_more(entries@, at as int);
        }
        let patch = entry.patch as usize;
        if patch >= count { return Err(Unsound::Unnamed); }
        if patch > named { return Err(Unsound::Patches); }
        if patch == named { named += 1; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(entries@.take(at as int) =~= entries@); }
    if named == count { Ok(()) } else { Err(Unsound::Unused) }
}

/// The overlay that `bytes` are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(overlay) ==> counted(texts(overlay.patches@), overlay.entries@)
        && proper(texts(overlay.patches@), overlay.entries@)
        && bytes@ == written(texts(overlay.patches@), overlay.entries@),
))]
pub(super) fn read<'a>(bytes: &'a [u8]) -> Result<Overlay<'a>, Unsound> {
    let mut input = Reader::new(bytes);
    match input.u8() {
        Ok(encoding) => if encoding != ENCODING { return Err(Unsound::Encoding); },
        Err(_) => return Err(Unsound::Truncated),
    }
    let patches = match read_patches(&mut input) { Ok(patches) => patches, Err(_) => return Err(Unsound::Truncated) };
    let entries = match read_entries(&mut input) { Ok(entries) => entries, Err(_) => return Err(Unsound::Truncated) };
    if input.finish().is_err() { return Err(Unsound::Trailing); }
    if !all_distinct(patches.as_slice()) { return Err(Unsound::Repeated); }
    if let Err(why) = in_order(entries.as_slice(), patches.len()) { return Err(why); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= written(texts(patches@), entries@)); }
    Ok(Overlay { patches, entries })
}

/// The stored form of an overlay, where the encoding counts all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(bytes) ==> bytes@ == written(texts(patches@), entries@),
    out is Ok <==> counted(texts(patches@), entries@),
))]
pub(super) fn write(patches: &[&[u8]], entries: &[Entry]) -> Result<Vec<u8>, Excess> {
    if patches.len() > u16::MAX as usize { return Err(Excess::Patches); }
    if entries.len() > u32::MAX as usize { return Err(Excess::Pages); }
    let mut out: Vec<u8> = Vec::new();
    field::put(&mut out, &[ENCODING]);
    field::put_u16(&mut out, patches.len() as u16);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost front = out@;
        let ghost keys = texts(patches@);
    }
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(front =~= seq![ENCODING] + bytes16(keys.len() as u16));
        assert(out@ =~= front + keys_written(keys.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= patches@.len(), keys == texts(patches@),
            out@ == front + keys_written(keys.take(at as int)),
            forall|i: int| 0 <= i < at ==> (#[trigger] keys[i]).len() <= u16::MAX,
        decreases patches@.len() - at,
    ))]
    while at < patches.len() {
        let key = patches[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(keys[at as int] == key@); }
        if key.len() > u16::MAX as usize { return Err(Excess::Key); }
        field::put_u16(&mut out, key.len() as u16);
        field::put(&mut out, key);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = keys.take(at as int);
            one_more_key(before, key@);
            assert(keys.take(at + 1) =~= before.push(key@));
            assert(out@ =~= front + keys_written(keys.take(at + 1)));
        }
        at += 1;
    }
    field::put_u32(&mut out, entries.len() as u32);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost middle = out@; }
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(keys.take(keys.len() as int) =~= keys);
        assert(middle =~= front + keys_written(keys) + bytes32(entries@.len() as u32));
        assert(out@ =~= middle + entries_written(entries@.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= entries@.len(), out@ == middle + entries_written(entries@.take(at as int)),
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let entry = entries[at];
        entry.write(&mut out);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = entries@.take(at as int);
            one_more_page(before, entry);
            assert(entries@.take(at + 1) =~= before.push(entry));
            assert(out@ =~= middle + entries_written(entries@.take(at + 1)));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@.take(entries@.len() as int) =~= entries@);
        assert(out@ =~= written(keys, entries@));
    }
    Ok(out)
}
