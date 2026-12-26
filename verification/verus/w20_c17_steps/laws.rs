//! Compositions of the shipped contracts at the caller boundaries.

use crate::{aggregate_step, candidates_step, key_step, parquet_step, pool_lineage_step, removal_step};
use vstd::prelude::*;

verus! {

proof fn production_samples_keep_the_default_compression(seed: u64)
    requires parquet_step::sampled(seed),
    ensures
        !parquet_step::plain(Some(seed)),
        parquet_step::level(false) > parquet_step::level(true),
{
}

proof fn one_archive_group_holds_four_indexed_groups()
    ensures parquet_step::rows(true) == 4 * parquet_step::rows(false),
{
}

proof fn a_closed_singleton_finds_exactly_the_position(row: usize, held: u128, target: u128)
    requires !candidates_step::before(held, target),
    ensures candidates_step::inside(Some(held), target)
        <==> (candidates_step::located(row, Some(held), target) == Some(row)),
{
}

proof fn numeric_averages_and_extrema_agree_on_admission(temporal: bool, lexical: bool)
    ensures
        aggregate_step::avg(false, true, false) is Float,
        aggregate_step::comparable(false, aggregate_step::ordered(true, temporal, lexical)),
{
}

proof fn clock_observations_commute(a: (bool, bool, bool), b: (bool, bool, bool))
    ensures aggregate_step::observed(a, b) == aggregate_step::observed(b, a),
{
}

proof fn a_settled_object_needs_a_walk(known: bool, held: Option<bool>)
    requires !removal_step::pending(held),
    ensures !removal_step::covered(known, removal_step::pending(held), false),
{
}

proof fn a_negative_walk_cannot_release_an_unordered_claim()
    ensures
        removal_step::reader::<u128>(Some(None)) is None,
        removal_step::holds(None),
{
}

proof fn the_private_key_sequence_accounts_for_the_seed()
    ensures
        key_step::prefix().len() == 16,
        key_step::prefix()[1] + 2 == key_step::prefix().len() + 32,
        key_step::private_field()[1] == key_step::private_field()[3] + 2,
{
}

proof fn the_path_precheck_keeps_every_valid_pair(cell: Seq<u8>, pool: Seq<u8>)
    requires pool_lineage_step::component(cell), pool_lineage_step::component(pool),
    ensures pool_lineage_step::path_size((cell.len() + 1 + pool.len()) as int),
{
}

proof fn a_component_cannot_hide_a_separator(name: Seq<u8>, at: int)
    requires pool_lineage_step::component(name), 0 <= at < name.len(),
    ensures name[at] != 47,
{
    assert(pool_lineage_step::allowed(name[at]));
}

}
