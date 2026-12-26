//! Composition laws for the decisions used by the six production callers.

use crate::{born_step, filter_step, head_evidence_step, stated_step, window_step};
use vstd::prelude::*;

verus! {

/// Without an epoch there is no expectation, however well its entries are formed.
proof fn an_expectation_names_something(most: usize)
    ensures
        stated_step::once_each(0, 0, most),
        !stated_step::names_some(false, false, 0),
{
}

/// Every place that a mismatch can name comes back from the refusal that carries it.
proof fn every_place_can_be_carried(place: u32)
    ensures stated_step::is_place(Some(place as u64)),
{
}

/// No two places are read at the same turn, so the order of the looks is one order.
proof fn looks_have_their_own_turns(one: born_step::Look, other: born_step::Look)
    requires born_step::rank(one) == born_step::rank(other),
    ensures one == other,
{
}

/// The recorded end is read after the birth record, and the spent ids after everything else.
proof fn the_spent_ids_are_read_last(look: born_step::Look)
    ensures
        born_step::rank(born_step::Look::Named) < born_step::rank(born_step::Look::Ended),
        born_step::rank(look) <= born_step::rank(born_step::Look::Spent),
{
}

/// Two proofs that admit one replacement prove the same cut.
proof fn one_cut_admits(one: born_step::ProvedCut, other: born_step::ProvedCut)
    requires
        born_step::at_birth(one), born_step::at_birth(other),
        one.born_version == other.born_version, one.born_micros == other.born_micros,
    ensures one == other,
{
}

/// Of the terms of a range only an operand can make a comparison fail.
proof fn only_an_operand_fails_in_a_range(term: filter_step::Term)
    requires filter_step::in_range(term), !filter_step::cannot_fail(term),
    ensures term is Operand,
{
}

/// A relation that a relationship may read stays readable for every later one.
proof fn a_later_relationship_reads_as_much(shown: Seq<bool>, before: int, later: int, relation: int)
    requires window_step::emitted(shown, before, relation), before <= later,
    ensures window_step::emitted(shown, later, relation),
{
}

/// In a sound order the place of a relationship is the only one that it has.
proof fn a_relationship_runs_at_one_place(run: Seq<usize>, one: int, other: int)
    requires
        forall|i: int, j: int| 0 <= i < j < run.len() ==> #[trigger] run[i] != #[trigger] run[j],
        0 <= one < run.len(), 0 <= other < run.len(), run[one] == run[other],
    ensures one == other,
{
    if one < other {
        assert(run[one] != run[other]);
    } else if other < one {
        assert(run[other] != run[one]);
    }
}

/// A tuple that no relation gave a row holds none of them, not even the base.
proof fn an_empty_mask_holds_nothing(relation: u8)
    requires relation < 8,
    ensures !window_step::present(0, relation),
{
    assert((0u8 >> relation) & 1u8 != 1u8) by (bit_vector) requires relation < 8u8;
}

/// The feed says that the data goes on elsewhere only for a seal whose memo can be read.
proof fn only_a_readable_seal_continues(cause: head_evidence_step::Cause)
    ensures
        head_evidence_step::told_of(cause) is Continued <==> cause == (head_evidence_step::Cause::Terminal { readable: true }),
        !(head_evidence_step::told_of(cause) is Dropped),
{
}

}
