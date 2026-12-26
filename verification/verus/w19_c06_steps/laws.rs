//! Composition laws for the decisions used by the six production callers.

use crate::{certificate_step, effect_step, ended_step, loss_step, schema_step};
use crate::ingress_step::{answer, handed_on, loss, witness_headers, Loss};
use vstd::prelude::*;

verus! {

/// A relayed bounded answer still needs a witness even if the caller did not request its disclosure.
fn suppressing_the_header_cannot_waive_admission(marker: Option<bool>) {
    let headers = witness_headers(false, marker);
    let absent = answer::<u64>(None, false, headers.ask_pool, false);
    assert(absent is Refuse);
    assert(headers.report_deadline == (marker == Some(true)));
}

/// Losing an unknown or mutating call to either deadline or disconnect leaves its outcome open.
fn neither_loss_settles_a_possible_write(expired: bool, changes: Option<bool>, error: u64) {
    let claim = handed_on(changes).effect();
    let lost = loss(expired, claim, error);
    let retained = match lost {
        Loss::Deadline(effect) => effect,
        Loss::Channel(effect, original) => {
            assert(original == error);
            effect
        }
    };
    assert((retained is MayHaveApplied) == (changes != Some(false)));
}

/// Two parameters take the same reservation in either order, and each of them adds to it.
proof fn a_reservation_ignores_the_order_of_parameters(bytes: nat, one: nat, other: nat)
    ensures
        bytes + schema_step::parameter_bytes(one as int) + schema_step::parameter_bytes(other as int)
            == bytes + schema_step::parameter_bytes(other as int) + schema_step::parameter_bytes(one as int),
        bytes + schema_step::parameter_bytes(one as int) > bytes,
{
}

/// An operator over operands that have their planned types keeps its planned type, also where one of them is NULL.
proof fn a_planned_operand_never_turns_an_operator_null(null: bool, reads_null: bool)
    ensures !schema_step::turns_null(true, null, reads_null),
{
}

/// Nodes with the same number of inputs differ only in whether they aggregate.
proof fn the_inputs_of_a_node_tell_its_shape(one: schema_step::NodeShape, other: schema_step::NodeShape)
    requires
        schema_step::inputs_of(one) == schema_step::inputs_of(other),
        one is Aggregate <==> other is Aggregate,
    ensures one == other,
{
}

/// The digest of a member begins with a byte that no member of another form has.
proof fn members_of_two_forms_have_two_bytes(one: ended_step::MemberForm, other: ended_step::MemberForm)
    ensures ended_step::form_byte(one) == ended_step::form_byte(other) ==> one == other,
{
}

/// A name that is understood was read, so a certificate that our own issuers may give is one that a customer's may give too.
proof fn what_our_issuers_may_name_a_customer_may_name(understood: bool, readable: bool)
    requires
        understood ==> readable,
        certificate_step::taken(certificate_step::Issuer::Ours, understood, readable),
    ensures certificate_step::taken(certificate_step::Issuer::Customer, understood, readable),
{
}

/// A fork that names no database makes no live attachment, whatever the key of its row is.
proof fn an_attachment_without_its_fork_is_never_live(is_subject: bool, is_anchor: bool)
    ensures !effect_step::keyed_by_its_table(effect_step::BindingTable::Attachments, is_subject, is_anchor, false),
{
}

/// The subject keys a live row of the bindings alone: it makes no attachment live.
proof fn a_subject_keys_no_attachment(forked: bool)
    ensures
        effect_step::keyed_by_its_table(effect_step::BindingTable::Bindings, true, false, forked),
        !effect_step::keyed_by_its_table(effect_step::BindingTable::Attachments, true, false, forked),
{
}

/// The policy of a reader ends at or before the cut, and less than a second before it.
proof fn a_reader_ends_with_its_cut(expires_at: int)
    ensures
        loss_step::second_of(expires_at) * 1_000_000 <= expires_at,
        expires_at < (loss_step::second_of(expires_at) + 1) * 1_000_000,
{
}

/// A cut that expires later never ends its reader earlier.
proof fn a_later_cut_never_ends_its_reader_earlier(one: int, other: int)
    requires one <= other,
    ensures loss_step::second_of(one) <= loss_step::second_of(other),
{
}

/// Each period that is shorter than one that can be counted can be counted too.
proof fn a_shorter_period_can_be_counted(shorter: int, longer: int)
    requires 0 < shorter <= longer, loss_step::is_period(longer),
    ensures loss_step::is_period(shorter),
{
}

}
