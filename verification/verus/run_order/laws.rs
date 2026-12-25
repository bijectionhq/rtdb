// What a whole order of a join has.

use crate::run_order::*;
use vstd::prelude::*;

verus! {

/// Each relationship ran once and behind all that it needs.
pub(crate) open spec fn lawful(steps: Seq<Step>, order: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < order.len() ==> order[i] < steps.len() && #[trigger] may_run(steps, order.take(i), order[i] as int)
}

/// RUN-ORDER-1: an order that is built step by step is lawful as far as it goes.
fn another_step(steps: &[Step], order: &mut Vec<usize>) -> (more: bool)
    requires lawful(steps@, old(order)@),
    ensures lawful(steps@, final(order)@), more == (final(order)@.len() == old(order)@.len() + 1),
{
    let ghost before = order@;
    let slice = order.as_slice();
    proof { assert(slice@ == before); }
    match next(steps, slice) {
        Some(at) => {
            order.push(at);
            proof {
                assert forall|i: int| 0 <= i < order@.len() implies #[trigger] order@[i] < steps@.len() by {
                    if i < before.len() {
                        assert(may_run(steps@, before.take(i), before[i] as int));
                    }
                }
                assert forall|i: int| 0 <= i < order@.len() implies
                    #[trigger] may_run(steps@, order@.take(i), order@[i] as int) by {
                    if i < before.len() {
                        assert(order@.take(i) =~= before.take(i));
                        assert(may_run(steps@, before.take(i), before[i] as int));
                    } else {
                        assert(order@[i] == at);
                        assert(order@.take(i) =~= before);
                    }
                }
            }
            true
        }
        None => false,
    }
}

}
