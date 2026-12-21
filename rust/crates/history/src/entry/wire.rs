//! The canonical length-delimited fields of history/entry.proto.
//! Keep the body borrowed until the caller checks each name and
//! constructs the final section. The empty payload is a present field.

#![allow(unexpected_cfgs)]

use rtdb_value::{schema::{Framed, SchemaId}, submessage};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

const SECTION: u8 = 10;
const FAMILY: u8 = 10;
const SCHEMA: u8 = 18;
const PAYLOAD: u8 = 26;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn fields(frame: &Framed) -> (Seq<u8>, Seq<u8>, Seq<u8>) {
        let f = frame.fields();
        (encode_utf8(f.0), f.1@, f.2)
    }

    pub open spec fn body(parts: (Seq<u8>, Seq<u8>, Seq<u8>)) -> Seq<u8> {
        submessage::bytes(10, parts.0) +
            (submessage::bytes(18, parts.1) + submessage::bytes(26, parts.2))
    }

    pub open spec fn bodies(frames: Seq<Framed>) -> Seq<Seq<u8>> {
        frames.map_values(|f: Framed| body(fields(&f)))
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>, Seq<u8>)> {
        if let Some((name, rest)) = submessage::parse(bytes, 10) {
            if let Some((id, last)) = submessage::parse(rest, 18) {
                if let Some((payload, tail)) = submessage::parse(last, 26) {
                    if id.len() == 32 && tail.len() == 0 { Some((name, id, payload)) }
                    else { None }
                } else { None }
            } else { None }
        } else { None }
    }

    pub proof fn framed(parts: (Seq<u8>, Seq<u8>, Seq<u8>))
        requires parts.0.len() <= u64::MAX, parts.1.len() == 32, parts.2.len() <= u64::MAX,
        ensures
            parse(body(parts)) == Some(parts),
            38 + parts.0.len() + parts.2.len() <= body(parts).len() <= 56 + parts.0.len() + parts.2.len(),
    {
        let last = submessage::bytes(26, parts.2);
        let rest = submessage::bytes(18, parts.1) + last;
        submessage::appended(10, parts.0, rest);
        submessage::appended(18, parts.1, last);
        submessage::appended(26, parts.2, Seq::empty());
        assert(last + Seq::<u8>::empty() =~= last);
        assert(rtdb_value::varint::bytes(32).len() == 1);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + submessage::bytes(10, body(fields(frame))),
    body(fields(frame)).len() <= u64::MAX,
    parse(body(fields(frame))) == Some(fields(frame)),
))]
fn append(out: &mut Vec<u8>, frame: &Framed) {
    let mut section = Vec::new();
    submessage::append(&mut section, FAMILY, frame.family().as_bytes());
    submessage::append(&mut section, SCHEMA, &frame.schema().0);
    submessage::append(&mut section, PAYLOAD, frame.bytes());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(section@ =~= body(fields(frame)));
        framed(fields(frame));
    }
    submessage::append(out, SECTION, &section);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == submessage::rows(10, bodies(frames@)),
    submessage::scan(10, out@, Seq::empty()) == Some((bodies(frames@), Seq::empty())),
    forall|i: int| 0 <= i < frames@.len() ==>
        parse(#[trigger] bodies(frames@)[i]) == Some(fields(&frames@[i])),
))]
pub(super) fn encode(frames: &[Framed]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames.len(),
            out@ == submessage::rows(10, bodies(frames@.take(i as int))),
            forall|j: int| 0 <= j < i ==> #[trigger] bodies(frames@)[j].len() <= u64::MAX &&
                parse(bodies(frames@)[j]) == Some(fields(&frames@[j])),
        decreases frames.len() - i,
    ))]
    while i < frames.len() {
        append(&mut out, &frames[i]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let extended = bodies(frames@.take(i + 1));
            assert(extended.drop_last() =~= bodies(frames@.take(i as int)));
            assert(extended.last() == bodies(frames@)[i as int]);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(frames@.take(i as int) =~= frames@);
        submessage::with_rows(10, bodies(frames@), Seq::empty());
        assert(out@ + Seq::<u8>::empty() =~= out@);
    }
    out
}

/// The entry has only the repeated section field. Nothing follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (submessage::scan(10, input@, Seq::empty()) matches Some((_, tail)) && tail.len() == 0),
    out matches Some(parts) ==>
        submessage::scan(10, input@, Seq::empty()) == Some((submessage::borrowed(parts@), Seq::empty())) &&
        input@ == submessage::rows(10, submessage::borrowed(parts@)) &&
        2 * parts@.len() <= input@.len(),
))]
pub(super) fn sections(input: &[u8]) -> Option<Vec<&[u8]>> {
    let (parts, tail) = submessage::unpack(input, SECTION)?;
    if !tail.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tail@ =~= Seq::<u8>::empty());
        assert(input@ =~= submessage::rows(10, submessage::borrowed(parts@)));
    }
    Some(parts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (schema@.len() == 32),
    out matches Some(id) ==> id.0@ == schema@,
))]
fn descriptor(schema: &[u8]) -> Option<SchemaId> {
    if schema.len() != 32 { return None; }
    let mut id = [0; 32];
    id.copy_from_slice(schema);
    Some(SchemaId(id))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == parse(input@).is_none(),
    out matches Some((name, id, payload)) ==>
        parse(input@) == Some((name@, id.0@, payload@)) &&
        input@ == body((name@, id.0@, payload@)),
))]
pub(super) fn read(input: &[u8]) -> Option<(&[u8], SchemaId, &[u8])> {
    let (name, rest) = submessage::split(input, FAMILY)?;
    let (schema, last) = submessage::split(rest, SCHEMA)?;
    let id = descriptor(schema)?;
    let (payload, tail) = submessage::split(last, PAYLOAD)?;
    if !tail.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(last@ =~= submessage::bytes(26, payload@));
        assert(input@ =~= body((name@, id.0@, payload@)));
    }
    Some((name, id, payload))
}

/// Construct the owned frame once the caller has decoded its family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.fields() == (family@, schema.0, payload@),
))]
pub(super) fn restore(family: String, schema: SchemaId, payload: &[u8]) -> Framed {
    let mut bytes = Vec::with_capacity(payload.len());
    bytes.extend_from_slice(payload);
    Framed::from_parts(family, schema, bytes)
}

pub(super) enum Refusal {
    Envelope,
    Section,
    Family,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The one operation supplied by the string library at the typed boundary.
    pub(super) open spec fn utf8<F: Fn(&[u8]) -> Option<String>>(decode: F) -> bool {
        &&& forall|name: &[u8]| #[trigger] decode.requires((name,))
        &&& forall|name: &[u8], text: Option<String>| #[trigger] decode.ensures((name,), text) ==> {
            &&& text.is_some() == vstd::utf8::valid_utf8(name@)
            &&& text matches Some(s) ==> s@ == vstd::utf8::decode_utf8(name@)
        }
    }

    pub(super) open spec fn refusal(bytes: Seq<u8>) -> Option<Refusal> {
        match parse(bytes) {
            None => Some(Refusal::Section),
            Some((name, _, _)) =>
                if vstd::utf8::valid_utf8(name) { None } else { Some(Refusal::Family) },
        }
    }

    pub(super) open spec fn clean(raw: Seq<Seq<u8>>, n: int) -> bool {
        forall|i: int| 0 <= i < n ==> #[trigger] refusal(raw[i]) == None
    }

    pub(super) open spec fn exact(frames: Seq<Framed>) -> bool {
        forall|i: int| 0 <= i < frames.len() ==>
            parse(#[trigger] bodies(frames)[i]) == Some(fields(&frames[i]))
    }

    pub(super) open spec fn decoded(input: Seq<u8>, answer: Result<Vec<Framed>, Refusal>) -> bool {
        match submessage::scan(10, input, Seq::empty()) {
            Some((raw, rest)) if rest.len() == 0 => match answer {
                Ok(frames) => raw == bodies(frames@) && exact(frames@) &&
                    input == submessage::rows(10, bodies(frames@)) && clean(raw, raw.len() as int),
                Err(why) => exists|i: int| 0 <= i < raw.len() &&
                    clean(raw, i) && #[trigger] refusal(raw[i]) == Some(why),
            },
            _ => answer == Err(Refusal::Envelope),
        }
    }
}

/// Decode the first malformed section as a refusal. A malformed outer
/// envelope fails before any name is interpreted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires utf8(text),
    ensures decoded(input@, out),
))]
pub(super) fn decode<F: Fn(&[u8]) -> Option<String>>(
    input: &[u8], text: F,
) -> Result<Vec<Framed>, Refusal> {
    let Some(raw) = sections(input) else { return Err(Refusal::Envelope); };
    let mut frames = Vec::with_capacity(raw.len());
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bodies(frames@) =~= submessage::borrowed(raw@).take(0));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            utf8(text),
            i <= raw.len(),
            frames.len() == i,
            submessage::scan(10, input@, Seq::empty()) == Some((submessage::borrowed(raw@), Seq::empty())),
            input@ == submessage::rows(10, submessage::borrowed(raw@)),
            bodies(frames@) == submessage::borrowed(raw@).take(i as int),
            clean(submessage::borrowed(raw@), i as int), exact(frames@),
        decreases raw.len() - i,
    ))]
    while i < raw.len() {
        let bytes = raw[i];
        let Some((name, schema, payload)) = read(bytes) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(refusal(submessage::borrowed(raw@)[i as int]) == Some(Refusal::Section)); }
            return Err(Refusal::Section);
        };
        let decoded_name = text(name);
        #[cfg(verus_keep_ghost)]
        proof! { assert(text.ensures((name,), decoded_name)); }
        let Some(family) = decoded_name else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(refusal(submessage::borrowed(raw@)[i as int]) == Some(Refusal::Family)); }
            return Err(Refusal::Family);
        };
        let frame = restore(family, schema, payload);
        #[cfg(verus_keep_ghost)]
        proof! {
            vstd::utf8::decode_utf8_encode_utf8(name@);
            let all = submessage::borrowed(raw@);
            let extended = bodies(frames@.push(frame));
            assert(body(fields(&frame)) == bytes@);
            assert(extended =~= bodies(frames@).push(bytes@));
            assert(extended =~= all.take(i + 1));
            assert(refusal(all[i as int]) == None);
            assert(clean(all, i + 1));
            assert forall|j: int| 0 <= j < extended.len() implies
                parse(#[trigger] extended[j]) == Some(fields(&frames@.push(frame)[j])) by {
                if j < i {
                    assert(extended[j] == bodies(frames@)[j]);
                } else {
                    assert(extended[j] == bytes@);
                }
            }
        }
        frames.push(frame);
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(submessage::borrowed(raw@).take(i as int) =~= submessage::borrowed(raw@)); }
    Ok(frames)
}
