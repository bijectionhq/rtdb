//! A valid protobuf message cannot start with a zero tag. Reserve that
//! byte for one length-delimited critical extension. Neither the decoder
//! nor the installed interpreter has to guess where the next body starts.

#![allow(unexpected_cfgs)]

use rtdb_value::{submessage, varint};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ordinary(body: Seq<u8>) -> bool {
    body.len() > 0 && body[0] != 0
}

pub(super) open spec fn optional(extension: Option<&[u8]>) -> Option<Seq<u8>> {
    match extension { Some(data) => Some(data@), None => None }
}

pub(super) open spec fn wire(extension: Option<Seq<u8>>, body: Seq<u8>) -> Seq<u8> {
    match extension {
        Some(data) => submessage::bytes(0, data) + body,
        None => body,
    }
}

pub(super) open spec fn parse(input: Seq<u8>) -> Option<(Option<Seq<u8>>, Seq<u8>)> {
    if ordinary(input) { Some((None, input)) }
    else {
        match submessage::parse(input, 0) {
            Some((data, body)) if ordinary(body) => Some((Some(data), body)),
            _ => None,
        }
    }
}

pub(super) proof fn recover(extension: Option<Seq<u8>>, body: Seq<u8>)
    requires ordinary(body), extension matches Some(data) ==> data.len() <= u64::MAX,
    ensures parse(wire(extension, body)) == Some((extension, body)),
{
    if let Some(data) = extension {
        submessage::appended(0, data, body);
        assert(wire(extension, body)[0] == 0);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ordinary(body@) &&
            (extension matches Some(data) ==> wire(optional(extension), body@).len() <= isize::MAX),
        out matches Some(bytes) ==> bytes@ == wire(optional(extension), body@) &&
            parse(bytes@) == Some((optional(extension), body@)),
))]
pub(super) fn attach(extension: Option<&[u8]>, body: Vec<u8>) -> Option<Vec<u8>> {
    if body.is_empty() || body[0] == 0 { return None; }
    let Some(data) = extension else { return Some(body); };
    let width = varint::encoded_len(data.len() as u64);
    let size = 1 + width as u128 + data.len() as u128 + body.len() as u128;
    if size > isize::MAX as u128 { return None; }
    let mut out = Vec::with_capacity(size as usize);
    submessage::append(&mut out, 0, data);
    out.extend_from_slice(body.as_slice());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= wire(optional(extension), body@));
        recover(optional(extension), body@);
    }
    Some(out)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires parse(input@) matches Some((Some(_), _)) ==> call_requires(require, ()),
    ensures
        (out == Ok(None)) <==> parse(input@) is None,
        out matches Ok(Some((extension, body))) ==>
            parse(input@) == Some((optional(extension), body@)) &&
            input@ == wire(optional(extension), body@) && ordinary(body@) &&
            (extension is Some ==> call_ensures(require, (), Ok(()))),
        out matches Err(error) ==> parse(input@) matches Some((Some(_), _)) &&
            call_ensures(require, (), Err(error)),
))]
pub(super) fn split<E, F: Fn() -> Result<(), E>>(
    input: &[u8], require: F,
) -> Result<Option<(Option<&[u8]>, &[u8])>, E> {
    if input.is_empty() { return Ok(None); }
    if input[0] != 0 { return Ok(Some((None, input))); }
    let Some((data, body)) = submessage::split(input, 0) else { return Ok(None); };
    if body.is_empty() || body[0] == 0 { return Ok(None); }
    require()?;
    Ok(Some((Some(data), body)))
}

/// Interpret only the exact extension at this receipt's own position.
/// A failure of the installed interpreter is returned unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires extension matches Some(data) ==> call_requires(check, (data, position)),
    ensures
        (out == Ok(None)) <==> extension is None,
        extension matches Some(data) ==> match out {
            Ok(Some(bytes)) => bytes@ == data@ && call_ensures(check, (data, position), Ok(())),
            Err(error) => call_ensures(check, (data, position), Err(error)),
            _ => false,
        },
))]
pub(super) fn admit<'a, E, F: Fn(&'a [u8], u64) -> Result<(), E>>(
    extension: Option<&'a [u8]>, position: u64, check: F,
) -> Result<Option<Vec<u8>>, E> {
    let Some(data) = extension else { return Ok(None); };
    check(data, position)?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(data);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= data@); }
    Ok(Some(bytes))
}
