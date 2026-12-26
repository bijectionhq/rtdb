//! Composition laws for the decisions of the feed page, the remedies, the Flight SQL actions and the writer roll.

use crate::{action_step, page_evidence_step, remedy_step, roll_lead_step};
use vstd::prelude::*;

verus! {

/// A put that shows no image has a transition that counts none.
proof fn a_fresh_put_counts_no_image(partial: bool, matched: u32, before: usize)
    requires
        page_evidence_step::agreed(page_evidence_step::Claim::Fresh, true, before),
        page_evidence_step::counted(partial, true, false, matched, before),
    ensures matched == 0, !partial,
{
}

/// A put that shows what it replaced has a transition that counts exactly one image.
proof fn a_shown_put_counts_one_image(partial: bool, matched: u32, before: usize)
    requires
        page_evidence_step::agreed(page_evidence_step::Claim::Shown, true, before),
        page_evidence_step::counted(partial, true, false, matched, before),
    ensures matched == 1,
{
}

/// Only a put says what it replaced.
proof fn a_delete_states_nothing(claim: page_evidence_step::Claim, before: usize)
    requires page_evidence_step::agreed(claim, false, before),
    ensures claim is Unstated,
{
}

/// A remedy that a refusal took into its context is the one that its reader finds.
proof fn a_written_remedy_is_read_again<K, V, E>(key: K, remedy: V)
    ensures
        remedy_step::entry_of(key, remedy_step::accepted::<V, E>(Ok(remedy))) == Some((key, remedy)),
        remedy_step::read::<V, E>(Some(Ok(remedy))) == Some(remedy),
{
}

/// A result that is funded inside its envelope is funded as a plain reply too.
proof fn an_envelope_costs_no_less_than_a_reply(encoded: usize, type_url: usize)
    requires action_step::charge(encoded * 3 + type_url + 1024) is Some,
    ensures
        action_step::charge(encoded + 256) is Some,
        action_step::charge(encoded + 256)->0 < action_step::charge(encoded * 3 + type_url + 1024)->0,
{
}

/// Two normal spans of one length are the same span, so the comparison of spans decides every pair.
proof fn a_length_has_one_normal_span(one: (u64, u32), other: (u64, u32))
    requires
        roll_lead_step::normal(one),
        roll_lead_step::normal(other),
        roll_lead_step::total(one) == roll_lead_step::total(other),
    ensures one == other,
{
    assert(one.0 == other.0);
    assert(one.1 == other.1);
}

}
