//! Composition laws for the decisions used by the six production callers.

use crate::{
    join_spill_step, lineage_secrets_step, pool_reads_step, refusal_step, selection_step, selection_step::Connective,
    traversal_step, word::Word,
};
use vstd::prelude::*;

verus! {

/// A relation that a step gives may be read by every later one, and none given before is lost.
proof fn a_given_relation_stays_given(mask: u8, relation: u8, other: u8)
    requires relation < 8, other < 8,
    ensures
        traversal_step::has(mask | (1u8 << relation), relation as int),
        traversal_step::has(mask, other as int) ==> traversal_step::has(mask | (1u8 << relation), other as int),
{
    assert((mask | (1u8 << relation)) & (1u8 << relation) != 0) by (bit_vector) requires relation < 8;
    assert(mask & (1u8 << other) != 0 ==> (mask | (1u8 << relation)) & (1u8 << other) != 0) by (bit_vector)
        requires relation < 8, other < 8;
}

/// Before the first step only the base may be read.
proof fn the_base_alone_is_given_first(relation: u8)
    requires relation < 8,
    ensures traversal_step::has(1u8, relation as int) <==> relation == 0,
{
    assert((1u8 & (1u8 << relation)) != 0 <==> relation == 0) by (bit_vector) requires relation < 8;
}

/// A page that is not yet full is always asked for a row, and never for more than a side holds.
proof fn an_open_slice_wants_a_row(shown: bool, partial: bool, paired: int, limit: int)
    requires 0 <= paired < limit,
    ensures 1 <= traversal_step::wanted(shown, partial, paired, limit) <= limit,
{
}

/// The charge of a part grows with its rows, so a smaller batch never takes more scratch.
proof fn a_smaller_batch_charges_no_more(parts: usize, list: usize, fewer: usize, rows: usize, row: usize)
    requires fewer <= rows,
    ensures join_spill_step::dealt(parts, list, fewer, row) <= join_spill_step::dealt(parts, list, rows, row),
{
    assert(fewer * row <= rows * row) by (nonlinear_arith) requires fewer <= rows, row >= 0;
}

/// A database that is lost says so, whatever else a code says of it.
proof fn a_lost_database_says_lost(retired: bool, ended: bool, damaged: bool)
    ensures
        refusal_step::coded(true, retired, ended, damaged) is Lost,
        refusal_step::coded(false, false, false, false) == Word::NotKnown,
{
}

/// Only AND and OR tell unknown from false. A predicate, and a conjunct of one, do not.
proof fn a_predicate_tells_no_unknown()
    ensures
        !selection_step::tells_unknown(None),
        !selection_step::tells_unknown(Some(Connective::Every)),
        selection_step::tells_unknown(Some(Connective::And)),
{
}

/// No text is both an id and a name with another hyphen: at each place a hyphen excludes a digit.
proof fn a_hyphen_is_no_digit(at: int, byte: u8)
    requires pool_reads_step::spelled(at, byte),
    ensures byte == 45 <==> pool_reads_step::hyphened(at),
{
}

/// A home whose settings are not those of both of its buckets is not attested, however the pair compares.
proof fn another_bucket_is_never_attested(drifts: usize, primary: bool, replica: bool)
    ensures
        !primary || !replica ==> !lineage_secrets_step::sound(drifts, primary, replica),
        lineage_secrets_step::sound(drifts, primary, replica) ==> drifts == 0,
{
}

}
