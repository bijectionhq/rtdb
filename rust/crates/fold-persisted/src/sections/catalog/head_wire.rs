//! CatalogHeadSnapshot in registers.proto. Preserve the exact pending
//! cut bytes until the checked cut reader has consumed the whole field.
//! Punctures and the last root are opaque here and use their own codecs.

#![allow(unexpected_cfgs)]

use crate::sections::FlushCut;
use rtdb_storage_encoding::submessage;
#[cfg(verus_keep_ghost)]
use {super::cut_wire, vstd::prelude::*};

const PENDING: u8 = 18;
const ROOT: u8 = 26;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn cut(c: Option<FlushCut>) -> Option<Seq<u8>> {
        match c { Some(c) => Some(c.wire()), None => None }
    }

    pub open spec fn root(r: Option<&[u8]>) -> Option<Seq<u8>> {
        match r { Some(r) => Some(r@), None => None }
    }

    pub open spec fn field(tag: u8, value: Option<Seq<u8>>) -> Seq<u8> {
        match value { Some(v) => submessage::bytes(tag, v), None => Seq::empty() }
    }

    pub open spec fn optional(input: Seq<u8>, tag: u8) ->
        Option<(Option<Seq<u8>>, Seq<u8>)>
    {
        if input.len() > 0 && input[0] == tag {
            match submessage::parse(input, tag) {
                Some((v, tail)) => Some((Some(v), tail)),
                None => None,
            }
        } else { Some((None, input)) }
    }

    pub open spec fn parse(input: Seq<u8>) ->
        Option<(Seq<Seq<u8>>, Option<Seq<u8>>, Option<Seq<u8>>)>
    {
        if let Some((punctures, remaining)) = submessage::scan(10, input, Seq::empty()) {
            if let Some((pending, last)) = optional(remaining, 18) {
                if let Some((root, tail)) = optional(last, 26) {
                    if tail.len() == 0 &&
                        !(pending matches Some(bytes) && !cut_wire::complete(bytes)) {
                        Some((punctures, pending, root))
                    } else { None }
                } else { None }
            } else { None }
        } else { None }
    }

    pub open spec fn wire(values: Seq<Seq<u8>>, pending: Option<Seq<u8>>, last: Option<Seq<u8>>) -> Seq<u8> {
        submessage::rows(10, values) + (field(18, pending) + field(26, last))
    }

    pub proof fn with_optional(tag: u8, value: Option<Seq<u8>>, tail: Seq<u8>)
        requires
            value matches Some(v) ==> v.len() <= u64::MAX,
            tail.len() == 0 || tail[0] != tag,
        ensures optional(field(tag, value) + tail, tag) == Some((value, tail)),
    {
        if let Some(v) = value {
            submessage::appended(tag, v, tail);
            assert((field(tag, value) + tail)[0] == tag);
        } else {
            assert(field(tag, value) + tail =~= tail);
        }
    }

    pub proof fn installed(values: Seq<Seq<u8>>, pending: Option<FlushCut>, last: Option<Seq<u8>>)
        requires
            forall|i: int| 0 <= i < values.len() ==> #[trigger] values[i].len() <= u64::MAX,
            last matches Some(v) ==> v.len() <= u64::MAX,
        ensures parse(wire(values, cut(pending), last)) == Some((values, cut(pending), last)),
    {
        let root = field(26, last);
        let suffix = field(18, cut(pending)) + root;
        if let Some(c) = pending {
            c.exact();
            assert(suffix[0] == 18);
        } else {
            assert(suffix =~= root);
        }
        if last.is_some() { assert(root[0] == 26); }
        submessage::with_rows(10, values, suffix);
        with_optional(18, cut(pending), root);
        with_optional(26, last, Seq::empty());
        assert(root + Seq::<u8>::empty() =~= root);
    }
}

/// Write in field order. The nested cut goes straight from its
/// canonical encoder into the one length-delimited slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == wire(submessage::owned(punctures@), cut(pending), root(last)),
    parse(out@) == Some((submessage::owned(punctures@), cut(pending), root(last))),
))]
pub(crate) fn encode(punctures: &[Vec<u8>], pending: Option<FlushCut>, last: Option<&[u8]>) -> Vec<u8> {
    let mut out = submessage::pack(10, punctures);
    if let Some(c) = pending {
        submessage::append(&mut out, PENDING, &c.payload());
    }
    if let Some(r) = last {
        submessage::append(&mut out, ROOT, r);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        installed(submessage::owned(punctures@), pending, root(last));
        assert(out@ =~= wire(submessage::owned(punctures@), cut(pending), root(last)));
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == optional(input@, tag).is_none(),
    out matches Some((v, tail)) ==> optional(input@, tag) == Some((root(v), tail@)) &&
        input@ == field(tag, root(v)) + tail@,
))]
fn take_optional(input: &[u8], tag: u8) -> Option<(Option<&[u8]>, &[u8])> {
    if input.is_empty() || input[0] != tag { return Some((None, input)); }
    let (value, rest) = submessage::split(input, tag)?;
    Some((Some(value), rest))
}

pub(crate) struct Fields<'a> {
    pub(crate) punctured: Vec<&'a [u8]>,
    pub(crate) pending: Option<FlushCut>,
    pub(crate) last_root: Option<&'a [u8]>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == parse(input@).is_none(),
    out matches Some(f) ==> parse(input@) ==
        Some((submessage::borrowed(f.punctured@), cut(f.pending), root(f.last_root))) &&
        input@ == wire(submessage::borrowed(f.punctured@), cut(f.pending), root(f.last_root)),
))]
pub(crate) fn decode(input: &[u8]) -> Option<Fields<'_>> {
    let (punctured, rest) = submessage::unpack(input, 10)?;
    let (raw, remaining) = take_optional(rest, PENDING)?;
    let (last_root, tail) = take_optional(remaining, ROOT)?;
    if !tail.is_empty() { return None; }
    let pending = match raw {
        Some(bytes) => Some(FlushCut::read_payload(bytes)?),
        None => None,
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= wire(submessage::borrowed(punctured@), cut(pending), root(last_root))); }
    Some(Fields { punctured, pending, last_root })
}
