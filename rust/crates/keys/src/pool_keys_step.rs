//! The envelope of a wrapped pool key, and whose key a generation has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn begins(bytes: Seq<u8>, format: Seq<u8>) -> bool {
    &&& format.len() <= bytes.len()
    &&& forall|i: int| 0 <= i < format.len() ==> #[trigger] bytes[i] == format[i]
}

/// Whether `wrapped` is an envelope of `format`: the format, and at least one byte after it.
pub open spec fn enveloped(wrapped: Seq<u8>, format: Seq<u8>) -> bool {
    begins(wrapped, format) && format.len() < wrapped.len()
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> begins(bytes@, format@),
))]
pub(super) fn has_format(bytes: &[u8], format: &[u8]) -> bool {
    if bytes.len() < format.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= format@.len(),
            format@.len() <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == format@[k],
        decreases format@.len() - i,
    ))]
    while i < format.len() {
        if bytes[i] != format[i] { return false; }
        i += 1;
    }
    true
}

/// Where the wrapped key begins in its envelope. An envelope without one is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> enveloped(wrapped@, format@),
        out matches Some(start) ==> start == format@.len(),
))]
pub(super) fn key_start(wrapped: &[u8], format: &[u8]) -> Option<usize> {
    if has_format(wrapped, format) && format.len() < wrapped.len() { Some(format.len()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == format@ + ciphertext@,
))]
pub(super) fn envelope(format: &[u8], ciphertext: &[u8]) -> Vec<u8> {
    let mut wrapped = Vec::new();
    wrapped.extend_from_slice(format);
    wrapped.extend_from_slice(ciphertext);
    #[cfg(verus_keep_ghost)]
    proof! { assert(wrapped@ =~= format@ + ciphertext@); }
    wrapped
}

/// The drawn key, if the key home took it and not the key of another node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if won { Some(drawn) } else { None }),
))]
pub(super) fn own_key<K>(won: bool, drawn: K) -> Option<K> {
    if won { Some(drawn) } else { None }
}
