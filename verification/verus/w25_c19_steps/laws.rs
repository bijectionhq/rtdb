//! Composition of the production steps at retry, counting, sealing and answer boundaries.

use crate::{act_sends_step, ended_node_step, footprint_step, import_step, replaced_step, stages_step};
use vstd::prelude::*;

verus! {

/// Both replacement modes keep the complete comparison object from the one read.
fn compared_object<K: Copy, B: Copy, T: Copy>(key: K, bytes: B, tag: T) {
    let read = replaced_step::bind(key, Some((bytes, tag)));
    if let Some(object) = read {
        let plain = replaced_step::unsealed::<K, _>(object);
        let unsealed = replaced_step::object(plain);
        let sealed = replaced_step::object(replaced_step::Over::<K, _>::Judged(object));
        assert(unsealed == Some((key, bytes, tag)) && sealed == unsealed);
    } else {
        assert(false);
    }
}

proof fn uncertainty_survives_the_next_refusal(prior: bool, unknown: bool, marked: bool)
    requires prior || unknown,
    ensures
        marked || act_sends_step::mark(act_sends_step::outstanding(prior, unknown), marked),
        act_sends_step::outstanding(act_sends_step::outstanding(prior, unknown), false),
{
}

proof fn object_order_preserves_the_lower_bound(bytes: u64, first: u64, second: u64)
    ensures
        footprint_step::total(footprint_step::total(bytes as int, first as int), second as int)
            == footprint_step::total(footprint_step::total(bytes as int, second as int), first as int),
        footprint_step::total(footprint_step::total(bytes as int, first as int), second as int) >= bytes,
{
}

proof fn an_exact_empty_root_has_no_suffix(empty: bool, bare: bool, position: u64, bytes: u64)
    requires footprint_step::exact(empty, bare, position),
    ensures footprint_step::total(bytes as int, position as int) == bytes,
{
}

proof fn last_round_spends_the_budget(round: u8, limit: u8)
    requires ended_node_step::can_settle(round, limit), round + 1 == limit,
    ensures !ended_node_step::can_settle((round + 1) as u8, limit),
{
}

proof fn matching_tenure_binds_the_database_and_both_coordinates(
    same_database: bool, same_head: bool, epoch: u64, seal: u64, next_epoch: u64, next_seal: u64,
)
    requires
        replaced_step::same(same_database, same_head),
        replaced_step::stamp(epoch, seal) == replaced_step::stamp(next_epoch, next_seal),
    ensures same_database && same_head && epoch == next_epoch && seal == next_seal,
{
}

proof fn a_new_erase_needs_its_own_complete_closure(source: bool, position: bool, complete: bool)
    requires import_step::admitted(!import_step::inherited(0, false), import_step::identifies(source, position) && complete),
    ensures source && position && complete,
{
}

proof fn a_replay_never_waits(replayed: bool, above: bool)
    requires replayed,
    ensures !stages_step::deferred(if stages_step::consult(replayed) { Some(above) } else { None }),
{
}

}
