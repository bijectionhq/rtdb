//! Exact observations through both encoded checkpoint entries.

use crate::{
    head_pages,
    placement::{self, Entry, admitted, lookup, member, placed},
    schema::{Framed, SchemaId},
    validation::accepts,
    wire,
};
use vstd::prelude::*;

verus! {

pub(super) open spec fn same(a: Seq<Framed>, b: Seq<Framed>) -> bool {
    &&& a.len() == b.len()
    &&& forall|i: int| 0 <= i < a.len() ==> #[trigger] a[i].fields() == b[i].fields()
}

pub(super) open spec fn answer(xs: Seq<Framed>, key: Seq<char>) -> Option<(Seq<char>, [u8; 32], Seq<u8>)> {
    match lookup(xs, key) {
        Some(frame) => Some(frame.fields()),
        None => None,
    }
}

proof fn prefix(a: Seq<Framed>, b: Seq<Framed>)
    requires same(a, b), a.len() > 0,
    ensures same(a.drop_last(), b.drop_last()), a.last().fields() == b.last().fields(),
{
    assert(a[a.len() - 1].fields() == b[a.len() - 1].fields());
    assert forall|i: int| 0 <= i < a.drop_last().len() implies
        #[trigger] a.drop_last()[i].fields() == b.drop_last()[i].fields() by {
        assert(a.drop_last()[i] == a[i] && b.drop_last()[i] == b[i]);
    }
}

proof fn same_answer(a: Seq<Framed>, b: Seq<Framed>, key: Seq<char>)
    requires same(a, b),
    ensures answer(a, key) == answer(b, key),
    decreases a.len(),
{
    reveal(lookup);
    if a.len() > 0 {
        prefix(a, b);
        same_answer(a.drop_last(), b.drop_last(), key);
    }
}

proof fn same_admission(a: Seq<Framed>, b: Seq<Framed>)
    requires same(a, b),
    ensures admitted(a, accepts()) == admitted(b, accepts()),
    decreases a.len(),
{
    reveal(admitted);
    if a.len() > 0 {
        prefix(a, b);
        same_admission(a.drop_last(), b.drop_last());
        same_answer(a.drop_last(), b.drop_last(), a.last().fields().0);
    }
}

proof fn same_side(a: Seq<Framed>, b: Seq<Framed>, names: Seq<&str>, side: bool)
    requires same(a, b), placed(a, names, side),
    ensures placed(b, names, side),
{
    assert forall|i: int| 0 <= i < b.len() implies
        member(#[trigger] b[i].fields().0, names) == side by {
        assert(a[i].fields() == b[i].fields());
    }
}

// The physical child cost excludes the descriptor in the top page.
// The inline entry contributes its body directly and has no children.
pub(super) fn installed_bytes(original: &[u8], limit: usize) -> (out: (Vec<u8>, Ghost<int>))
    requires original@.len() <= limit,
    ensures
        out.0@ == original@,
        out.1@ == original@.len() + 8 * head_pages::slots(original@.len() as int),
{
    let count = head_pages::count(original.len());
    let mut bytes = Vec::new();
    if count == 0 {
        bytes.extend_from_slice(original);
        return (bytes, Ghost(original@.len() as int));
    }
    proof { head_pages::bounds(original@.len() as int); }
    let mut i: usize = 0;
    let ghost mut cost: int = 0;
    while i < count
        invariant
            count == head_pages::slots(original@.len() as int),
            count > 0, i <= count,
            head_pages::WIDTH == 262144,
            (count - 1) * head_pages::WIDTH < original@.len() <= count * head_pages::WIDTH,
            original@.len() <= limit,
            bytes@ == if i == count { original@ } else { original@.take(i * head_pages::WIDTH) },
            cost == bytes@.len() + 8 * i,
        decreases count - i,
    {
        let wire = head_pages::page(original, i).unwrap();
        let accepted = head_pages::append(&mut bytes, wire.as_slice(), i, count, limit);
        assert(accepted);
        proof {
            cost = cost + wire@.len();
            if i + 1 == count {
                assert(bytes@ =~= original@);
            } else {
                assert(bytes@ =~= original@.take((i + 1) * head_pages::WIDTH));
            }
        }
        i += 1;
    }
    (bytes, Ghost(cost))
}

// Reverse direction. The supplied bytes need not come from our writer.
// Any admitted slot can be renamed and republished unchanged, independently
// of earlier bytes or the contents of any later slots.
pub(super) fn renamed(
    mut prefix: Vec<u8>, raw: &[u8], slot: usize, total: usize, suffix: &[u8], limit: usize,
) -> (out: Option<Vec<u8>>)
    requires
        slot + 1 == total ==> suffix@.len() == 0,
        prefix@.len() + raw@.len() - 8 + suffix@.len() <= limit,
    ensures
        (out is Some) == (head_pages::valid(raw@, slot as int, total as int)
            && prefix@.len() == slot * head_pages::WIDTH),
        out matches Some(wire) ==> wire@ == raw@,
{
    if !head_pages::append(&mut prefix, raw, slot, total, limit) { return None; }
    prefix.extend_from_slice(suffix);
    proof {
        head_pages::bounds(prefix@.len() as int);
        assert(slot < head_pages::slots(prefix@.len() as int));
        assert(head_pages::part(prefix@, slot as int) =~= raw@.skip(8));
        assert(raw@ =~= head_pages::frame(raw@.skip(8)));
    }
    head_pages::page(prefix.as_slice(), slot)
}

// Encode once. The decoder's slot contract alone identifies every
// returned frame, independent of vector identities and capacities.
pub(super) fn readback<F: Fn(&[u8]) -> Option<String>>(frames: &[Framed], text: F, top: bool) -> (out: Vec<Framed>)
    requires crate::submessage::utf8(text),
    ensures same(frames@, out@),
{
    let original = wire::encode(frames);
    // Use the entry's exact length as the budget. The page proof above
    // also applies at every larger limit, including the reader's limit
    // for a representable Rust slice.
    let bytes = if top { installed_bytes(original.as_slice(), original.len()).0 } else { original };
    proof {
        let raw = wire::bodies(frames@);
        reveal(crate::submessage::rows);
        if frames@.len() > 0 {
            assert(crate::submessage::bytes(10, raw.last()).len() >= 1);
        }
        assert((bytes@.len() == 0) == (frames@.len() == 0));
        assert forall|i: int| 0 <= i < raw.len() implies #[trigger] wire::refusal(raw[i]) == None by {
            assert(wire::parse(raw[i]) == Some(wire::fields(&frames@[i])));
            vstd::utf8::encode_utf8_valid_utf8(frames@[i].fields().0);
        }
    }
    let decoded = wire::decode(bytes.as_slice(), text).ok().unwrap();
    proof {
        assert forall|i: int| 0 <= i < frames@.len() implies
            #[trigger] frames@[i].fields() == decoded@[i].fields() by {
            let a = frames@[i];
            let b = decoded@[i];
            assert(wire::parse(wire::bodies(frames@)[i]) == Some(wire::fields(&a)));
            assert(wire::parse(wire::bodies(decoded@)[i]) == Some(wire::fields(&b)));
            assert(wire::fields(&a) == wire::fields(&b));
            vstd::utf8::encode_utf8_decode_utf8(a.fields().0);
            vstd::utf8::encode_utf8_decode_utf8(b.fields().0);
            assert(a.fields().1 =~= b.fields().1);
        }
    }
    decoded
}

pub(super) fn reload<F: Fn(&[u8]) -> Option<String>>(entry: Entry, text: F, top: bool) -> (out: Entry)
    requires crate::submessage::utf8(text), admitted(entry.frames(), accepts()),
    ensures same(entry.frames(), out.frames()), admitted(out.frames(), accepts()),
{
    let decoded = readback(entry.sections(), text, top);
    proof { same_admission(entry.frames(), decoded@); }
    Entry::checked(decoded).ok().unwrap()
}

// Whichever page owns a queried family, joining the admitted
// readbacks recovers its exact answer, including an absent key.
pub(super) fn installed<F: Fn(&[u8]) -> Option<String> + Copy>(
    entry: Entry, names: &[&str], text: F,
) -> (out: Entry)
    requires
        crate::submessage::utf8(text), admitted(entry.frames(), accepts()),
        placement::page(entry.frames(), names@, false).len() > 0,
    ensures
        admitted(out.frames(), accepts()),
        out.frames().len() == entry.frames().len(),
        forall|key: Seq<char>| #[trigger] answer(out.frames(), key) == answer(entry.frames(), key),
{
    let (a, b) = entry.split(names);
    let empty = a.is_empty();
    assert(!empty);
    proof {
        placement::on_side(entry.frames(), names@, false, Seq::empty());
        placement::on_side(entry.frames(), names@, true, Seq::empty());
        placement::admitted_side(entry.frames(), names@, false, accepts());
        placement::admitted_side(entry.frames(), names@, true, accepts());
    }
    let top = reload(a, text, true);
    let schema = reload(b, text, false);
    proof {
        same_side(a.frames(), top.frames(), names@, false);
        same_side(b.frames(), schema.frames(), names@, true);
        placement::admitted_join(top.frames(), schema.frames(), names@, accepts());
    }
    let joined = top.join(schema, names).unwrap();
    proof {
        assert forall|key: Seq<char>| #[trigger] answer(joined.frames(), key) == answer(entry.frames(), key) by {
            placement::on_side(entry.frames(), names@, false, key);
            placement::on_side(entry.frames(), names@, true, key);
            same_answer(a.frames(), top.frames(), key);
            same_answer(b.frames(), schema.frames(), key);
            placement::concatenated(top.frames(), schema.frames(), key);
        }
    }
    joined
}


// Preserve arbitrary neighboring registers. The catalog need not be
// the first, the last or the only top-page family.
proof fn inserted(xs: Seq<Framed>, i: int, frame: Framed)
    requires
        0 <= i <= xs.len(), admitted(xs, accepts()),
        accepts()(frame.fields().0), lookup(xs, frame.fields().0) == None,
    ensures
        admitted(xs.insert(i, frame), accepts()),
        forall|key: Seq<char>| #[trigger] lookup(xs.insert(i, frame), key) ==
            if key == frame.fields().0 { Some(frame) } else { lookup(xs, key) },
    decreases xs.len(),
{
    reveal(admitted);
    reveal(lookup);
    let next = xs.insert(i, frame);
    xs.insert_ensures(i, frame);
    if i == xs.len() {
        assert(next.drop_last() =~= xs);
        assert(next.last() == frame);
    } else {
        let prev = xs.drop_last();
        inserted(prev, i, frame);
        prev.insert_ensures(i, frame);
        assert(next.drop_last() =~= prev.insert(i, frame));
        assert(next.last() == xs.last());
        assert(lookup(next.drop_last(), xs.last().fields().0) == None);
    }
    assert forall|key: Seq<char>| #[trigger] lookup(next, key) ==
        if key == frame.fields().0 { Some(frame) } else { lookup(xs, key) } by {
        if i < xs.len() {
            assert(lookup(next.drop_last(), key) ==
                if key == frame.fields().0 { Some(frame) } else { lookup(xs.drop_last(), key) });
        }
    }
}

pub(super) struct Layout<'a> {
    pub others: Vec<Framed>,
    pub slot: usize,
    pub family: &'a str,
    pub schema: SchemaId,
    pub names: &'a [&'a str],
}

impl Layout<'_> {
    pub(super) open spec fn can_place(&self) -> bool {
        &&& self.slot <= self.others@.len()
        &&& admitted(self.others@, accepts())
        &&& accepts()(self.family@)
        &&& lookup(self.others@, self.family@) == None
        &&& !member(self.family@, self.names@)
    }
}

pub(super) fn catalog<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: Layout, payload: Vec<u8>, text: F,
) -> (out: Entry)
    requires crate::submessage::utf8(text), layout.can_place(),
    ensures answer(out.frames(), layout.family@) == Some((layout.family@, layout.schema.0, payload@)),
{
    let Layout { mut others, slot, family, schema, names } = layout;
    let section = Framed::from_parts(family.to_owned(), schema, payload);
    proof { inserted(others@, slot as int, section); }
    others.insert(slot, section);
    let all = Entry::checked(others).ok().unwrap();
    proof {
        assert(lookup(all.frames(), family@) == Some(section));
        placement::on_side(all.frames(), names@, false, family@);
        assert(placement::page(all.frames(), names@, false).len() > 0) by { reveal(lookup); }
    }
    let restored = installed(all, names, text);
    proof { assert(answer(restored.frames(), family@) == Some(section.fields())); }
    restored
}

pub(super) fn payload<'a>(restored: &'a Entry, family: &str, schema: SchemaId) -> (bytes: &'a [u8])
    requires answer(restored.frames(), family@) matches Some(parts) &&
        parts.0 == family@ && parts.1 == schema.0,
    ensures answer(restored.frames(), family@) == Some((family@, schema.0, bytes@)),
{
    let frame = restored.section(family).unwrap();
    frame.open_as(family, schema).ok().unwrap()
}

}
