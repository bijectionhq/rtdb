//! Each queue has its own slot and earlier slots get more service.

use crate::io_lane_w46_step::{Queue, rank, weight};
use vstd::prelude::*;

verus! {

proof fn queue_has_one_slot(queue: Queue, other: Queue)
    ensures
        rank(queue) < 3,
        rank(queue) == rank(other) <==> queue == other,
        weight(rank(queue)) > 0,
{
}

proof fn priority_orders_service(first: Queue, second: Queue)
    requires rank(first) < rank(second),
    ensures weight(rank(first)) > weight(rank(second)),
{
}

proof fn lane_shares()
    ensures
        weight(rank(Queue::Foreground)) == 8,
        weight(rank(Queue::Replay)) == 4,
        weight(rank(Queue::Background)) == 1,
{
}

}
