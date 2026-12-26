//! The envelope of a wrapped pool key, and what the answer of a key bucket says of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a caller wants of a generation.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Purpose {
    /// To seal under it, so both buckets have to hold it.
    Seal,
    /// To open what it sealed.
    Open,
}

/// What a bucket answers to a read of the key.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadAnswer<T, E> {
    Held(T),
    Nothing,
    /// The bucket does not answer, which says nothing of the key.
    Silent(E),
    Failed(E),
}

/// What a bucket answers to a write that asks for an absent key.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriteAnswer<E> {
    Stored,
    /// The bucket holds a key already.
    Taken,
    Failed(E),
}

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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own@ == kept@,
))]
pub(super) fn same_key(own: &[u8], kept: &[u8]) -> bool {
    if own.len() != kept.len() || !has_format(own, kept) { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(own@ =~= kept@); }
    true
}

/// The key that this call drew, if the buckets kept that one and not the key of another node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match drawn { Some(own) => if own.0 { Some(own.1) } else { None }, None => None },
))]
pub(super) fn own_key<K>(drawn: Option<(bool, K)>) -> Option<K> {
    match drawn {
        Some((kept, key)) => if kept { Some(key) } else { None },
        None => None,
    }
}

/// `unavailable` says of a failed read that the bucket did not answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(Some(wrapped)) => ReadAnswer::Held(wrapped),
        Ok(None) => ReadAnswer::Nothing,
        Err(error) => if unavailable { ReadAnswer::Silent(error) } else { ReadAnswer::Failed(error) },
    },
))]
pub(super) fn read_answer<T, E>(read: Result<Option<T>, E>, unavailable: bool) -> ReadAnswer<T, E> {
    match read {
        Ok(Some(wrapped)) => ReadAnswer::Held(wrapped),
        Ok(None) => ReadAnswer::Nothing,
        Err(error) => if unavailable { ReadAnswer::Silent(error) } else { ReadAnswer::Failed(error) },
    }
}

/// `conflict` says of a failed write that the bucket holds the key already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match write {
        Ok(_) => WriteAnswer::Stored,
        Err(error) => if conflict { WriteAnswer::Taken } else { WriteAnswer::Failed(error) },
    },
))]
pub(super) fn write_answer<T, E>(write: Result<T, E>, conflict: bool) -> WriteAnswer<E> {
    match write {
        Ok(_) => WriteAnswer::Stored,
        Err(error) => if conflict { WriteAnswer::Taken } else { WriteAnswer::Failed(error) },
    }
}

/// Whether a staged key goes to both buckets. One that only opens what it sealed is never drawn or copied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> purpose is Seal,
))]
pub(super) fn stages(purpose: Purpose) -> bool {
    match purpose { Purpose::Seal => true, Purpose::Open => false }
}
