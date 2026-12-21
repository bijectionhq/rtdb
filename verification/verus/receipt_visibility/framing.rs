//! Shared critical-extension framing for an ordinary transaction or
//! a retained body. The interpreter supplies the substantive verdict.

use super::*;
use vstd::prelude::*;

verus! {

proof fn unique(a: Option<Seq<u8>>, p: Seq<u8>, b: Option<Seq<u8>>, q: Seq<u8>)
    requires
        extension::ordinary(p), extension::ordinary(q),
        a matches Some(x) ==> x.len() <= u64::MAX,
        b matches Some(x) ==> x.len() <= u64::MAX,
    ensures (extension::wire(a, p) == extension::wire(b, q)) == (a == b && p == q),
{
    extension::recover(a, p);
    extension::recover(b, q);
}

/// A raw extension followed by an opaque StoredReceipt has two parses
/// at the outer framing layer. The interpreter must not choose a split.
proof fn raw_ambiguity(ext: Seq<u8>, payload: Seq<u8>, fields: body::Fields)
    requires payload.len() + 11 <= u64::MAX, ext.len() + 11 <= u64::MAX,
{
    let nested = submessage::bytes(10, payload);
    let extra = body::prefix(nested.len() as u64);
    let longer = body::frame(nested, fields);
    let shorter = body::frame(payload, fields);
    submessage::appended(10, payload, body::suffix(fields));
    body::recover(nested, fields);
    body::recover(payload, fields);
    varint::width(nested.len() as u64);
    assert(longer[0] == 10 && shorter[0] == 10);
    assert(longer =~= extra + shorter);
    assert(ext + longer =~= (ext + extra) + shorter);
    assert(ext.len() < (ext + extra).len() && longer.len() > shorter.len());
    unique(Some(ext), longer, Some(ext + extra), shorter);
    assert(extension::wire(Some(ext), longer) != extension::wire(Some(ext + extra), shorter));
}

fn unframe(bytes: &[u8], position: u64, accepted: &[u8], at: u64) {
    let allow = || -> (out: Result<(), ()>) ensures out == Ok(()), { Ok(()) };
    let Ok(Some((ext, body))) = extension::split(bytes, allow) else {
        assert(extension::parse(bytes@) is None);
        return;
    };
    let check = |data: &[u8], p: u64| -> (out: Result<(), u64>)
        ensures out == if data@ == accepted@ && p == at { Ok(()) } else { Err(p) },
    {
        let same = data == accepted;
        proof { if same { assert(data@ =~= accepted@); } }
        if same && p == at { Ok(()) } else { Err(p) }
    };
    let admitted = extension::admit(ext, position, check);
    assert(admitted is Err <==> (ext matches Some(x) && (x@ != accepted@ || position != at)));
    assert(admitted is Err ==> admitted == Err(position));
    assert(admitted matches Ok(Some(data)) ==> bytes@ == extension::wire(Some(data@), body@) &&
        position == at && data@ == accepted@);
    assert(admitted == Ok(None) ==> bytes@ == body@);
}

fn write(extension: Option<&[u8]>, body: Vec<u8>) {
    let Some(wire) = extension::attach(extension, body) else {
        assert(!extension::ordinary(body@) ||
            extension::wire(extension::optional(extension), body@).len() > isize::MAX);
        return;
    };
    let allow = || -> (out: Result<(), ()>) ensures out == Ok(()), { Ok(()) };
    let Ok(Some((observed, next))) = extension::split(wire.as_slice(), allow) else { assert(false); return; };
    assert(next@ == body@ && extension::optional(observed) == extension::optional(extension));
    if let Some(data) = extension {
        let width = varint::encoded_len(data.len() as u64);
        assert(wire@.len() == 1 + width + data@.len() + body@.len());
    } else {
        assert(wire@ == body@);
    }
}

/// A runtime that denies extensions can only return the unextended body.
pub(super) fn aligned(input: &[u8]) -> (out: Option<&[u8]>)
    ensures out is Some <==> extension::ordinary(input@),
        out matches Some(body) ==> body@ == input@,
{
    let deny = || -> (out: Result<(), ()>) ensures out == Err(()), { Err(()) };
    let Ok(Some((ext, body))) = extension::split(input, deny) else { return None; };
    assert(ext is None);
    Some(body)
}

} // verus!
