//! Exact observations through both encoded checkpoint entries.

use crate::{
    placement::{self, Entry, admitted, lookup, member, placed},
    schema::{Framed, SchemaId},
    validation::accepts,
    wire,
};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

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

// Encode once. The decoder's slot contract alone identifies every
// returned frame, independent of vector identities and capacities.
pub(super) fn readback<F: Fn(&[u8]) -> Option<String>>(frames: &[Framed], text: F) -> (out: Vec<Framed>)
    requires wire::utf8(text),
    ensures same(frames@, out@),
{
    let bytes = wire::encode(frames);
    proof {
        let raw = wire::bodies(frames@);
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

pub(super) fn reload<F: Fn(&[u8]) -> Option<String>>(entry: Entry, text: F) -> (out: Entry)
    requires obeys_cmp::<&str>(), wire::utf8(text), admitted(entry.frames(), accepts()),
    ensures same(entry.frames(), out.frames()), admitted(out.frames(), accepts()),
{
    let decoded = readback(entry.sections(), text);
    proof { same_admission(entry.frames(), decoded@); }
    Entry::checked(decoded).ok().unwrap()
}

// Whichever page owns a queried family, joining the admitted
// readbacks recovers its exact answer, including an absent key.
pub(super) fn installed<F: Fn(&[u8]) -> Option<String> + Copy>(
    entry: Entry, names: &[&str], text: F,
) -> (out: Entry)
    requires
        obeys_cmp::<&str>(), wire::utf8(text), admitted(entry.frames(), accepts()),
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
    let top = reload(a, text);
    let schema = reload(b, text);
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
    requires obeys_cmp::<&str>(), wire::utf8(text), layout.can_place(),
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
        assert(placement::page(all.frames(), names@, false).len() > 0);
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
