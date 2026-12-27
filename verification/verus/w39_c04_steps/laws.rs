//! Laws of the scalar keys, the pages of a series value, the origin of a root and the start after a loss.

use vstd::prelude::*;

verus! {

/// Two kinds never share a tag, so a key is read as the kind that wrote it.
proof fn a_tag_names_one_kind(one: scalar_key_step::Kind, other: scalar_key_step::Kind)
    requires scalar_key_step::tagged(one) == scalar_key_step::tagged(other),
    ensures one == other,
{
}

/// The words of two signed numbers stand in the order of the numbers.
proof fn words_keep_the_order(one: int, other: int, half: int)
    ensures one < other <==> scalar_key_step::lifted(one, half) < scalar_key_step::lifted(other, half),
{
}

/// The end of an escaped payload sorts before its continuation, so a payload stands before each longer one that it begins.
proof fn an_end_sorts_before_a_zero()
    ensures scalar_key_step::marked(scalar_key_step::Mark::End) < scalar_key_step::marked(scalar_key_step::Mark::Zero),
{
}

/// Negative decimals sort before zero, and zero before the positive ones.
proof fn signs_sort_as_their_numbers()
    ensures
        scalar_key_step::signed(scalar_key_step::Sign::Negative) < scalar_key_step::signed(scalar_key_step::Sign::Zero),
        scalar_key_step::signed(scalar_key_step::Sign::Zero) < scalar_key_step::signed(scalar_key_step::Sign::Positive),
{
}




/// No root stands on a checkpoint of its own log and of its parent's at once.
proof fn a_root_has_one_origin<T>(origin: root_basis_step::Origin<T>)
    ensures root_basis_step::own_of(origin) is None || root_basis_step::parent_of(origin) is None,
{
}

/// The birth of a child stands at position zero of its own log, whatever it inherits.
proof fn a_fork_is_born_at_zero<C>(parent: (u64, C), empty: C)
    ensures root_basis_step::cut_of(root_basis_step::own_of(root_basis_step::Origin::Fork(parent)), empty) == (0u64, empty),
{
}

/// The comma that joins the names of a header stands in no name.
proof fn the_separator_is_in_no_name()
    ensures !capabilities_step::lawful(44),
{
}

/// A successor that starts on another database keeps no position of the lost log.
proof fn a_foreign_start_keeps_nothing(own: bool, position: u64)
    requires !lost_end_w39_step::of_lost(Some(own)),
    ensures lost_end_w39_step::kept(own, position) == 0,
{
}

}
