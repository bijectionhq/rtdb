//! The envelope of a family's key: which pool's key wrapped it, and what that key sealed.
//!
//! The header names the pool, and the seal is bound to the whole header. So an envelope is opened by the key of the pool that
//! wrapped it or by none. `verification/verus/pool_envelope` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::format_tag::body;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const FORMAT: &[u8; 4] = b"RLP1";

#[cfg(verus_keep_ghost)]
verus! {

pub closed spec fn format() -> Seq<u8> { FORMAT@ }

/// The header that names `pool`.
pub open spec fn heads(pool: Seq<u8>) -> Seq<u8> { format() + seq![pool.len() as u8] + pool }

/// `bytes` are the envelope of what the key of `pool` sealed.
pub open spec fn wraps(bytes: Seq<u8>, pool: Seq<u8>, sealed: Seq<u8>) -> bool {
    pool.len() <= 255 && bytes == heads(pool) + sealed
}

} // verus!

/// The header of an envelope of `pool`, `None` for a name that its length byte cannot count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> pool@.len() <= 255,
        out matches Some(header) ==> header@ == heads(pool@),
))]
pub fn header(pool: &[u8]) -> Option<Vec<u8>> {
    if pool.len() > 255 { return None; }
    let mut out = Vec::new();
    out.extend_from_slice(FORMAT);
    out.push(pool.len() as u8);
    out.extend_from_slice(pool);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= heads(pool@)); }
    Some(out)
}

pub struct Envelope<'a> {
    pub pool: &'a [u8],
    /// All bytes before the seal.
    pub header: &'a [u8],
    pub sealed: &'a [u8],
}

/// The parts of `wrapped`, `None` for bytes that no header opens.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(parts) ==> wraps(wrapped@, parts.pool@, parts.sealed@) && parts.header@ == heads(parts.pool@),
        out is None ==> forall|pool: Seq<u8>, sealed: Seq<u8>| !#[trigger] wraps(wrapped@, pool, sealed),
))]
pub fn read(wrapped: &[u8]) -> Option<Envelope<'_>> {
    let Some(rest) = body(FORMAT, wrapped) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|pool: Seq<u8>, sealed: Seq<u8>| !#[trigger] wraps(wrapped@, pool, sealed) by {
                if wraps(wrapped@, pool, sealed) { assert(wrapped@.take(format().len() as int) =~= format()); }
            }
        }
        return None;
    };
    let length = if rest.len() == 0 { 0 } else { rest[0] as usize };
    if rest.len() == 0 || rest.len() - 1 < length {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|pool: Seq<u8>, sealed: Seq<u8>| !#[trigger] wraps(wrapped@, pool, sealed) by {
                if wraps(wrapped@, pool, sealed) {
                    assert(rest@ =~= seq![pool.len() as u8] + pool + sealed) by {
                        assert(rest@ =~= wrapped@.skip(format().len() as int));
                        assert(heads(pool) + sealed =~= format() + (seq![pool.len() as u8] + pool + sealed));
                    }
                    assert(rest@[0] == pool.len() as u8);
                }
            }
        }
        return None;
    }
    let (_, named) = rest.split_at(1);
    let (pool, sealed) = named.split_at(length);
    let (header, _) = wrapped.split_at(wrapped.len() - sealed.len());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= seq![length as u8] + pool@ + sealed@);
        assert(header@ =~= heads(pool@));
        assert(wrapped@ =~= header@ + sealed@);
    }
    Some(Envelope { pool, header, sealed })
}
