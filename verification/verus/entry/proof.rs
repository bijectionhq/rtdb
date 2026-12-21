#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/schema/frame.rs"]
pub mod schema;

#[path = "../../../rust/crates/value/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/value/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/history/src/entry/wire.rs"]
mod wire;
#[path = "../../../rust/crates/history/src/entry/placement.rs"]
mod placement;
#[path = "../../../rust/crates/history/src/entry/validation.rs"]
mod validation;

use placement::{Entry, admitted, admitted_join, admitted_side, concatenated, lookup, on_side};
use schema::{Framed, Mismatch, SchemaId};
use vstd::prelude::*;

verus! {

// Arbitrary input, including absent keys and repeated names in the selector.
fn placed(entry: Entry, names: &[&str], key: &str, Ghost(accepts): Ghost<spec_fn(Seq<char>) -> bool>) {
    let (a, b) = entry.split(names);
    proof {
        on_side(entry.frames(), names@, false, key@);
        on_side(entry.frames(), names@, true, key@);
        if admitted(entry.frames(), accepts) {
            admitted_side(entry.frames(), names@, false, accepts);
            admitted_side(entry.frames(), names@, true, accepts);
            admitted_join(a.frames(), b.frames(), names@, accepts);
        }
        concatenated(a.frames(), b.frames(), key@);
    }
    let Some(joined) = a.join(b, names) else { assert(false); return; };
    assert(admitted(entry.frames(), accepts) ==> admitted(joined.frames(), accepts));
    assert(lookup(joined.frames(), key@) == lookup(entry.frames(), key@));
    let answer = joined.section(key);
    assert(match answer {
        Some(f) => lookup(entry.frames(), key@) == Some(*f),
        None => lookup(entry.frames(), key@) == None,
    });
}

// Independent pages can be supplied by storage. Check both the
// refusal condition and the answer for every family on success.
fn joined(a: Entry, b: Entry, names: &[&str], key: &str, Ghost(accepts): Ghost<spec_fn(Seq<char>) -> bool>) {
    let Some(joined) = a.join(b, names) else {
        assert(!placement::placed(a.frames(), names@, false) || !placement::placed(b.frames(), names@, true));
        return;
    };
    proof {
        concatenated(a.frames(), b.frames(), key@);
        if placement::member(key@, names@) {
            placement::excluded(a.frames(), names@, false, key@);
        } else {
            placement::excluded(b.frames(), names@, true, key@);
        }
        if admitted(a.frames(), accepts) && admitted(b.frames(), accepts) {
            admitted_join(a.frames(), b.frames(), names@, accepts);
            assert(admitted(joined.frames(), accepts));
        }
    }
    let ghost source = if placement::member(key@, names@) { b.frames() } else { a.frames() };
    let answer = joined.section(key);
    assert(match answer {
        Some(f) => lookup(source, key@) == Some(*f),
        None => lookup(source, key@) == None,
    });
}

fn gate(family: String, id: [u8; 32], payload: Vec<u8>, requested: &str, wanted: [u8; 32]) {
    let frame = Framed::from_parts(family, SchemaId(id), payload);
    let own = frame.open_as(frame.family(), frame.schema());
    assert(own matches Ok(bytes) && bytes@ == payload@);

    let result = frame.open_as(requested, SchemaId(wanted));
    assert((result is Ok) == (family@ == requested@ && id == wanted));
    assert(result matches Ok(bytes) ==> bytes@ == payload@);
    assert((result == Err(Mismatch::Family)) == (family@ != requested@));
    assert((result == Err(Mismatch::Schema)) == (family@ == requested@ && id != wanted));
}

// On any typed sequence the reader exposes all and only the
// sections in their original order, including empty payloads.
fn emitted(frames: &[Framed], index: usize) {
    let output = wire::encode(frames);
    let raw = wire::sections(output.as_slice()).unwrap();
    assert(submessage::borrowed(raw@) == wire::bodies(frames@));
    assert(raw.len() == frames.len());
    if index >= frames.len() { return; }
    proof {
        assert(raw@[index as int]@ == wire::bodies(frames@)[index as int]);
    }
    let (name, id, payload) = wire::read(raw[index]).unwrap();
    let original = &frames[index];
    let expected_name = original.family().as_bytes();
    let expected_schema = original.schema();
    let expected_payload = original.bytes();
    assert(name@ == expected_name@);
    proof {
        vstd::utf8::encode_utf8_valid_utf8(original.fields().0);
        vstd::utf8::encode_utf8_decode_utf8(original.fields().0);
    }
    assert(vstd::utf8::valid_utf8(name@));
    assert(vstd::utf8::decode_utf8(name@) == original.fields().0);
    assert(id.0 =~= expected_schema.0);
    assert(payload@ == expected_payload@);
}

// A successful read is already canonical. No second encoding is
// necessary to exclude reordered, repeated or unknown fields.
fn accepted(input: &[u8], index: usize, decoded_name: String) {
    let Some(raw) = wire::sections(input) else { return; };
    assert(input@ == submessage::rows(10, submessage::borrowed(raw@)));
    if index >= raw.len() { return; }
    let Some((name, id, payload)) = wire::read(raw[index]) else { return; };
    assert(raw@[index as int]@ == wire::body((name@, id.0@, payload@)));
    assert(id.0@.len() == 32);
    let restored = wire::restore(decoded_name, id, payload);
    proof {
        // The standard library call at the typed boundary must perform
        // UTF-8 decoding. Any result meeting that contract reproduces
        // the section byte for byte.
        if vstd::utf8::valid_utf8(name@) && vstd::utf8::decode_utf8(name@) == decoded_name@ {
            vstd::utf8::decode_utf8_encode_utf8(name@);
            assert(wire::body(wire::fields(&restored)) == raw@[index as int]@);
        }
    }
}

// For every compliant UTF-8 conversion, restoring all frames and
// encoding the result reproduces every accepted byte.
fn reencode<F: Fn(&[u8]) -> Option<String>>(input: &[u8], text: F)
    requires wire::utf8(text),
{
    let Ok(frames) = wire::decode(input, text) else { return; };
    let again = wire::encode(frames.as_slice());
    assert(again@ == input@);
}

// Arbitrary sequence and arbitrary index. Name, exact descriptor
// and released bytes all survive the round trip in the same slot.
fn reopen<F: Fn(&[u8]) -> Option<String>>(frames: &[Framed], text: F, index: usize)
    requires wire::utf8(text),
{
    let bytes = wire::encode(frames);
    proof {
        let raw = wire::bodies(frames@);
        assert forall|i: int| 0 <= i < raw.len() implies #[trigger] wire::refusal(raw[i]) == None by {
            assert(wire::parse(raw[i]) == Some(wire::fields(&frames@[i])));
            vstd::utf8::encode_utf8_valid_utf8(frames@[i].fields().0);
        }
    }
    let Ok(restored) = wire::decode(bytes.as_slice(), text) else { assert(false); return; };
    assert(restored.len() == frames.len());
    if index >= frames.len() { return; }
    let again = wire::encode(restored.as_slice());
    assert(again@ == bytes@);
    let original = &frames[index];
    let actual = &restored[index];
    proof {
        let slot = index as int;
        assert(wire::parse(wire::bodies(frames@)[slot]) == Some(wire::fields(original)));
        assert(wire::parse(wire::bodies(restored@)[slot]) == Some(wire::fields(actual)));
        assert(wire::fields(actual) == wire::fields(original));
        vstd::utf8::encode_utf8_decode_utf8(original.fields().0);
        vstd::utf8::encode_utf8_decode_utf8(actual.fields().0);
        assert(actual.fields().1 =~= original.fields().1);
        assert(actual.fields() == original.fields());
    }
    let payload = actual.open_as(original.family(), original.schema());
    assert(payload matches Ok(p) && p@ == original.fields().2);
}

proof fn wrong_width(name: Seq<u8>, id: Seq<u8>, payload: Seq<u8>)
    requires name.len() <= u64::MAX, id.len() <= u64::MAX, id.len() != 32,
    ensures wire::parse(wire::body((name, id, payload))) == None,
{
    let last = submessage::bytes(26, payload);
    let rest = submessage::bytes(18, id) + last;
    submessage::appended(10, name, rest);
    submessage::appended(18, id, last);
}

proof fn missing_payload(name: Seq<u8>, id: Seq<u8>)
    requires name.len() <= u64::MAX, id.len() == 32,
    ensures wire::parse(submessage::bytes(10, name) + submessage::bytes(18, id)) == None,
{
    let rest = submessage::bytes(18, id);
    submessage::appended(10, name, rest);
    submessage::appended(18, id, Seq::empty());
    assert(rest + Seq::<u8>::empty() =~= rest);
}

proof fn extra_field(name: Seq<u8>, id: Seq<u8>, payload: Seq<u8>, extra: Seq<u8>)
    requires name.len() <= u64::MAX, id.len() == 32, payload.len() <= u64::MAX, extra.len() > 0,
    ensures wire::parse(wire::body((name, id, payload)) + extra) == None,
{
    let last = submessage::bytes(26, payload) + extra;
    let rest = submessage::bytes(18, id) + last;
    submessage::appended(10, name, rest);
    submessage::appended(18, id, last);
    submessage::appended(26, payload, extra);
    assert(wire::body((name, id, payload)) + extra =~= submessage::bytes(10, name) + rest);
}

proof fn torn(rows: Seq<Seq<u8>>, next: Seq<u8>, end: int)
    requires
        forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i].len() <= u64::MAX,
        next.len() <= u64::MAX, 0 < end < submessage::bytes(10, next).len(),
    ensures submessage::scan(10, submessage::rows(10, rows) +
        submessage::bytes(10, next).take(end), Seq::empty()) == None,
{
    let short = submessage::bytes(10, next).take(end);
    submessage::interrupted(10, next, end);
    assert(short[0] == 10);
    submessage::with_rows(10, rows, short);
}

// The smallest wrapped section has a present empty body and a
// one-byte nonempty family. The schema always occupies 34 bytes.
proof fn cost(name: Seq<u8>, schema: Seq<u8>, payload: Seq<u8>)
    requires name.len() > 0, schema.len() == 32,
        name.len() <= u64::MAX, payload.len() <= u64::MAX,
        wire::body((name, schema, payload)).len() <= u64::MAX,
    ensures
        40 + name.len() + payload.len() <=
            submessage::bytes(10, wire::body((name, schema, payload))).len()
            <= 67 + name.len() + payload.len(),
        (submessage::bytes(10, wire::body((name, schema, payload))).len() == 41) ==
            (name.len() == 1 && payload.len() == 0),
{
    wire::framed((name, schema, payload));
    let body = wire::body((name, schema, payload));
    submessage::appended(10, body, Seq::empty());
    if name.len() == 1 && payload.len() == 0 {
        assert(varint::bytes(1).len() == 1 && varint::bytes(0).len() == 1);
        assert(varint::bytes(32).len() == 1);
        assert(body.len() == 39);
        assert(varint::bytes(39).len() == 1);
    }
}

}

fn main() {}
