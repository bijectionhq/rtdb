//! A batch proof and a start proof name a segment by ids of one size, so either id can be compared with the other.
//! A higher genesis limit refuses no batch proof that a lower one takes, and no limit admits an empty genesis.

use crate::proof_w45_step::{batch_shape, start_shape};
use vstd::prelude::*;

verus! {

proof fn batch_and_start_ids_have_one_size(batch_id: int, genesis: int, limit: int, start_id: int, chain: int)
    requires
        batch_shape(batch_id, genesis, limit),
        start_shape(start_id, chain),
    ensures batch_id == start_id,
{
}

proof fn a_higher_limit_keeps_every_batch(id: int, genesis: int, lower: int, higher: int)
    requires
        lower <= higher,
        batch_shape(id, genesis, lower),
    ensures batch_shape(id, genesis, higher),
{
}

proof fn no_limit_admits_an_empty_genesis(id: int, limit: int)
    ensures !batch_shape(id, 0, limit),
{
}

}
