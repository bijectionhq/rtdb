//! When a birth submits work and what a move must forward before clearing a generation.

use crate::succession_w46_step::{has_work, newborn_timers};
use vstd::prelude::*;

verus! {

proof fn birth_batch(first: bool, indexes: bool, expiring: bool, stages: nat, built: nat)
    requires
        built == (if newborn_timers(first, indexes, expiring, stages).0 { 1nat } else { 0nat })
            + (if newborn_timers(first, indexes, expiring, stages).1 { stages } else { 0nat }),
    ensures
        has_work(built) <==> ((first && expiring) || (indexes && stages > 0)),
        indexes ==> stages <= built <= stages + 1,
        !indexes ==> built <= 1,
{
}

proof fn handover_batch<D, G>(listed: Seq<(D, G)>, forwarded: Seq<D>)
    requires forwarded == listed.map_values(|entry: (D, G)| entry.0),
    ensures
        has_work(listed.len()) <==> has_work(forwarded.len()),
        forwarded.len() == listed.len(),
        forall|i: int| 0 <= i < listed.len() ==> #[trigger] forwarded[i] == listed[i].0,
{
}

}
