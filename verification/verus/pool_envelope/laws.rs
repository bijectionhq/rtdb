//! An envelope names one pool, and it is the one that wrapped it.

use crate::envelope::{format, heads, read, wraps};
use vstd::prelude::*;

verus! {

/// The same bytes are the envelope of one pool and of one seal.
proof fn one_pool(bytes: Seq<u8>, pool: Seq<u8>, sealed: Seq<u8>, other: Seq<u8>, rest: Seq<u8>)
    requires
        wraps(bytes, pool, sealed),
        wraps(bytes, other, rest),
    ensures
        pool == other,
        sealed == rest,
{
    let at = format().len() as int;
    assert(bytes[at] == pool.len() as u8);
    assert(bytes[at] == other.len() as u8);
    assert(pool.len() == other.len());
    assert(bytes.subrange(at + 1, at + 1 + pool.len()) =~= pool);
    assert(bytes.subrange(at + 1, at + 1 + pool.len()) =~= other);
    assert(bytes.skip(heads(pool).len() as int) =~= sealed);
    assert(bytes.skip(heads(pool).len() as int) =~= rest);
}

/// The pool that wrapped a key is the one whose key opens it, over the very seal.
fn the_wrapping_pool_opens(wrapped: &[u8], Ghost(pool): Ghost<Seq<u8>>, Ghost(sealed): Ghost<Seq<u8>>)
    requires
        wraps(wrapped@, pool, sealed),
{
    match read(wrapped) {
        Some(parts) => {
            proof { one_pool(wrapped@, pool, sealed, parts.pool@, parts.sealed@); }
            assert(parts.pool@ == pool && parts.sealed@ == sealed);
        }
        None => { assert(!wraps(wrapped@, pool, sealed)); }
    }
}

}
