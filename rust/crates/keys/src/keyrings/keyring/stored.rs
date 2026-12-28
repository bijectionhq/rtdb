//! The bytes of a keyring behind its layout and its swap floor: four runs of entries, each behind its count.
//!
//! An entry is a head and a tail of fixed widths, with a text behind its length between them where its run has one. Every
//! number is big-endian, so the order of the bytes of a head is the order of its numbers. The punctures, the successors and
//! the names ascend, and each stands there once: an object has one name. So two readers of one keyring never see two names
//! for one object, and two different byte strings are never the same keyring.
//! `verification/verus/stored_keyring` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use {rtdb_storage_encoding::{byte_reader::{Misread, Reader}, field}, rtdb_value::lex_native::compare};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::big_endian::bytes32,
    rtdb_scalar::lex::{before, order, transitive},
    rtdb_storage_encoding::{byte_reader::bytes16_be, field::{joined, one_more_entry}},
    vstd::prelude::*,
};

/// What the entries of a run are made of.
#[derive(Clone, Copy)]
pub(super) struct Shape {
    pub head: usize,
    /// Whether a text stands behind the head.
    pub text: bool,
    pub tail: usize,
    /// Whether the entries ascend.
    pub ascends: bool,
    /// Whether the heads ascend, so that each head comes once.
    pub one_a_head: bool,
}

/// Depth and prefix of a node, and its seed. A puncture leaves the nodes in no order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NODES: Shape = Shape { head: 9, text: false, tail: 32, ascends: false, one_a_head: false };
/// Depth and prefix.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PUNCTURES: Shape = Shape { head: 9, text: false, tail: 0, ascends: true, one_a_head: true };
/// Object and page, the name of the patch, and its page, scope and segment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SUCCESSORS: Shape = Shape { head: 8, text: true, tail: 28, ascends: true, one_a_head: false };
/// Object, and its name.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NAMES: Shape = Shape { head: 4, text: true, tail: 0, ascends: true, one_a_head: true };

/// One entry. The text is empty where its run has none.
#[derive(Clone, Copy)]
pub(super) struct Entry<'a> {
    pub head: &'a [u8],
    pub text: &'a [u8],
    pub tail: &'a [u8],
}

/// The entries of a keyring, run after run.
pub(super) struct Stored<'a> {
    pub nodes: Vec<Entry<'a>>,
    pub punctures: Vec<Entry<'a>>,
    pub successors: Vec<Entry<'a>>,
    pub names: Vec<Entry<'a>>,
}

/// Why bytes are no keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsound {
    Truncated,
    Trailing,
    /// An entry does not come after the one before it.
    Order,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An entry as its three byte strings: head, text and tail.
pub(super) type Parts = (Seq<u8>, Seq<u8>, Seq<u8>);

pub(super) open spec fn parts(entry: Entry) -> Parts { (entry.head@, entry.text@, entry.tail@) }

pub(super) open spec fn all_parts(entries: Seq<Entry>) -> Seq<Parts> {
    Seq::new(entries.len(), |i: int| parts(entries[i]))
}

/// A text behind its length, where the run has one.
pub(super) open spec fn text_bytes(shape: Shape, text: Seq<u8>) -> Seq<u8> {
    if shape.text { bytes16_be(text.len() as u16) + text } else { Seq::empty() }
}

pub(super) open spec fn entry_bytes(shape: Shape, entry: Parts) -> Seq<u8> {
    entry.0 + (text_bytes(shape, entry.1) + entry.2)
}

pub(super) open spec fn entries_written(shape: Shape, entries: Seq<Parts>) -> Seq<u8> {
    joined(Seq::new(entries.len(), |i: int| entry_bytes(shape, entries[i])))
}

/// The entries of a run behind their count.
pub(super) open spec fn run_written(shape: Shape, entries: Seq<Parts>) -> Seq<u8> {
    bytes32(entries.len() as u32) + entries_written(shape, entries)
}

/// The stored form of a keyring behind its layout and its swap floor.
pub(super) open spec fn written(stored: Stored) -> Seq<u8> {
    run_written(NODES, all_parts(stored.nodes@)) + run_written(PUNCTURES, all_parts(stored.punctures@))
        + run_written(SUCCESSORS, all_parts(stored.successors@)) + run_written(NAMES, all_parts(stored.names@))
}

/// The order of two entries: by head, then by text, then by tail.
pub(super) open spec fn precedes(a: Parts, b: Parts) -> bool {
    before(a.0, b.0) || (a.0 == b.0 && (before(a.1, b.1) || (a.1 == b.1 && before(a.2, b.2))))
}

pub(super) open spec fn ascending(entries: Seq<Parts>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> precedes(#[trigger] entries[i], #[trigger] entries[j])
}

pub(super) open spec fn heads_ascend(entries: Seq<Parts>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> before((#[trigger] entries[i]).0, (#[trigger] entries[j]).0)
}

/// Whether the entries stand in the order that their run has.
pub(super) open spec fn in_order(shape: Shape, entries: Seq<Parts>) -> bool {
    (shape.ascends ==> ascending(entries)) && (shape.one_a_head ==> heads_ascend(entries))
}

pub(super) proof fn precedes_on(a: Parts, b: Parts, c: Parts)
    requires precedes(a, b), precedes(b, c),
    ensures precedes(a, c),
{
    if before(a.0, b.0) && before(b.0, c.0) { transitive(a.0, b.0, c.0); }
    if before(a.1, b.1) && before(b.1, c.1) { transitive(a.1, b.1, c.1); }
    if before(a.2, b.2) && before(b.2, c.2) { transitive(a.2, b.2, c.2); }
}

/// No entry comes before itself.
pub(super) proof fn not_before_itself(a: Parts)
    ensures !precedes(a, a),
{
    order(a.0, a.0);
    order(a.1, a.1);
    order(a.2, a.2);
}

proof fn one_more(shape: Shape, entries: Seq<Parts>, next: Parts)
    ensures entries_written(shape, entries.push(next)) == entries_written(shape, entries) + entry_bytes(shape, next),
{
    let each = Seq::new(entries.len(), |i: int| entry_bytes(shape, entries[i]));
    let more = entries.push(next);
    one_more_entry(each, entry_bytes(shape, next));
    assert(Seq::new(more.len(), |i: int| entry_bytes(shape, more[i])) =~= each.push(entry_bytes(shape, next)));
}

/// An entry behind the last one keeps the order.
proof fn one_behind(shape: Shape, entries: Seq<Parts>, next: Parts)
    requires
        in_order(shape, entries),
        entries.len() > 0 && shape.ascends ==> precedes(entries.last(), next),
        entries.len() > 0 && shape.one_a_head ==> before(entries.last().0, next.0),
    ensures in_order(shape, entries.push(next)),
{
    let more = entries.push(next);
    let last = entries.len() - 1;
    if shape.ascends {
        assert forall|i: int, j: int| 0 <= i < j < more.len() implies precedes(#[trigger] more[i], #[trigger] more[j]) by {
            assert(more[i] == entries[i]);
            if j < entries.len() {
                assert(more[j] == entries[j]);
            } else if i < last {
                assert(precedes(entries[i], entries[last]));
                precedes_on(entries[i], entries[last], next);
            }
        }
    }
    if shape.one_a_head {
        assert forall|i: int, j: int| 0 <= i < j < more.len()
            implies before((#[trigger] more[i]).0, (#[trigger] more[j]).0) by {
            assert(more[i] == entries[i]);
            if j < entries.len() {
                assert(more[j] == entries[j]);
            } else if i < last {
                assert(before(entries[i].0, entries[last].0));
                transitive(entries[i].0, entries[last].0, next.0);
            }
        }
    }
}

}

/// Whether `next` may stand behind `last` in a run of this shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out && shape.ascends ==> precedes(parts(last), parts(next)),
    out && shape.one_a_head ==> before(last.head@, next.head@),
))]
fn follows(shape: Shape, last: Entry<'_>, next: Entry<'_>) -> bool {
    if !shape.ascends && !shape.one_a_head { return true; }
    match compare(last.head, next.head) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => {
            if shape.one_a_head { return false; }
            match compare(last.text, next.text) {
                Ordering::Less => true,
                Ordering::Greater => false,
                Ordering::Equal => matches!(compare(last.tail, next.tail), Ordering::Less),
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Entry<'a> {
    /// The next entry of a run of this shape. A refusal may have taken a part of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(entry) ==> old(input).rest() == entry_bytes(shape, parts(entry)) + final(input).rest()
            && entry.head@.len() == shape.head && entry.tail@.len() == shape.tail,
    ))]
    fn read(shape: Shape, input: &mut Reader<'a>) -> Result<Self, Misread> {
        let head = input.take(shape.head)?;
        let text = if shape.text { input.prefixed16_be(u16::MAX as usize)? } else { input.take(0)? };
        let tail = input.take(shape.tail)?;
        let entry = Self { head, text, tail };
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(input).rest() =~= entry_bytes(shape, parts(entry)) + input.rest()); }
        Ok(entry)
    }

    /// Appends the entry. One that has not the widths of this shape, or a text whose length its field cannot hold, is
    /// refused and writes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(buffer)@ == old(buffer)@ + (if out { entry_bytes(shape, parts(self)) } else { Seq::empty() }),
        out == (self.head@.len() == shape.head && self.tail@.len() == shape.tail && self.text@.len() <= u16::MAX
            && (shape.text || self.text@.len() == 0)),
    ))]
    pub(super) fn write(self, shape: Shape, buffer: &mut Vec<u8>) -> bool {
        if self.head.len() != shape.head || self.tail.len() != shape.tail || self.text.len() > u16::MAX as usize
            || (!shape.text && self.text.len() != 0)
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(buffer@ =~= old(buffer)@ + Seq::<u8>::empty()); }
            return false;
        }
        field::put(buffer, self.head);
        if shape.text {
            let length = self.text.len() as u16;
            field::put(buffer, &[(length >> 8u16) as u8, length as u8]);
            field::put(buffer, self.text);
        }
        field::put(buffer, self.tail);
        #[cfg(verus_keep_ghost)]
        proof! { assert(buffer@ =~= old(buffer)@ + entry_bytes(shape, parts(self))); }
        true
    }
}

/// The entries of a run behind their count, in the order that the run has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(entries) ==> entries@.len() <= u32::MAX && in_order(shape, all_parts(entries@))
        && old(input).rest() == run_written(shape, all_parts(entries@)) + final(input).rest(),
))]
fn read_run<'a>(shape: Shape, input: &mut Reader<'a>) -> Result<Vec<Entry<'a>>, Unsound> {
    let count = match input.u32_be() { Ok(count) => count, Err(_) => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = input.rest(); }
    let mut entries: Vec<Entry<'a>> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all_parts(entries@).len() == 0);
        assert(entries_written(shape, all_parts(entries@)) + input.rest() =~= body);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            entries@.len() <= count,
            in_order(shape, all_parts(entries@)),
            entries_written(shape, all_parts(entries@)) + input.rest() == body,
        decreases count - entries@.len(),
    ))]
    while entries.len() < count as usize {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost so_far = all_parts(entries@);
            let ghost ahead = input.rest();
        }
        let entry = match Entry::read(shape, input) { Ok(entry) => entry, Err(_) => return Err(Unsound::Truncated) };
        if entries.len() > 0 {
            let last = entries[entries.len() - 1];
            if !follows(shape, last, entry) { return Err(Unsound::Order); }
            #[cfg(verus_keep_ghost)]
            proof! { assert(so_far.last() == parts(last)); }
        }
        entries.push(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all_parts(entries@) =~= so_far.push(parts(entry)));
            one_behind(shape, so_far, parts(entry));
            one_more(shape, so_far, parts(entry));
            assert(entries_written(shape, all_parts(entries@)) + input.rest() =~= entries_written(shape, so_far) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(input).rest() =~= run_written(shape, all_parts(entries@)) + input.rest()); }
    Ok(entries)
}

/// The entries that `bytes` are, all of them and nothing behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(stored) ==> bytes@ == written(stored)
        && in_order(PUNCTURES, all_parts(stored.punctures@))
        && in_order(SUCCESSORS, all_parts(stored.successors@))
        && in_order(NAMES, all_parts(stored.names@)),
))]
pub(super) fn read<'a>(bytes: &'a [u8]) -> Result<Stored<'a>, Unsound> {
    let mut input = Reader::new(bytes);
    let nodes = read_run(NODES, &mut input)?;
    let punctures = read_run(PUNCTURES, &mut input)?;
    let successors = read_run(SUCCESSORS, &mut input)?;
    let names = read_run(NAMES, &mut input)?;
    if input.finish().is_err() { return Err(Unsound::Trailing); }
    let stored = Stored { nodes, punctures, successors, names };
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= written(stored)); }
    Ok(stored)
}
