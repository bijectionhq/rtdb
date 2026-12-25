//! One generation of a pool has one key, whatever one bucket loses.

use crate::{
    contract::Law,
    pool_key_run::{primary_empty, primary_held, replica_empty, replica_held, Ask, End, PoolKeyRun, Refusal, Told},
};
use vstd::prelude::*;

verus! {

/// A key that seals or signs stood in both buckets, as the same bytes.
proof fn a_key_in_use_has_two_copies<W, E>(wrapped: W)
    requires <PoolKeyRun<E> as Law<Ask<W>, Told<W, E>, End<W, E>>>::meets(true, Ok(wrapped)),
    ensures primary_held(wrapped), replica_held(wrapped),
{
}

/// No second key is drawn for a generation while one bucket still holds its key.
proof fn a_lost_copy_draws_no_second_key<W, E>(run: PoolKeyRun<E>)
    requires <PoolKeyRun<E> as Law<Ask<W>, Told<W, E>, End<W, E>>>::awaits(&run, Ask::Draw),
    ensures primary_empty(), replica_empty(),
{
}

/// A key is told as missing only where the primary bucket said so. A bucket that does not answer is told as that.
proof fn a_silent_bucket_is_no_missing_key<W, E>(uses: bool)
    requires <PoolKeyRun<E> as Law<Ask<W>, Told<W, E>, End<W, E>>>::meets(uses, Err(Refusal::Missing)),
    ensures primary_empty(),
{
}

}
