//! Composition laws for the decisions used by the production callers.

use crate::{join_spill_step, lineage_secrets_step, pool_reads_step, selection_step, selection_step::Connective};
use vstd::prelude::*;

verus! {

/// The charge of a part grows with its rows, so a smaller batch never takes more scratch.
proof fn a_smaller_batch_charges_no_more(parts: usize, list: usize, fewer: usize, rows: usize, row: usize)
    requires fewer <= rows,
    ensures join_spill_step::dealt(parts, list, fewer, row) <= join_spill_step::dealt(parts, list, rows, row),
{
    assert(fewer * row <= rows * row) by (nonlinear_arith) requires fewer <= rows, row >= 0;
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
