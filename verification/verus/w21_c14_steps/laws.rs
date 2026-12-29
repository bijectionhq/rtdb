//! Composition laws for the five production step modules.

use vstd::prelude::*;
use crate::{agent_step, enrollment_step, evaluation_step, like_step, type_edn_step};

verus! {

proof fn short_escapes_take_precedence(ch: char, letter: char)
    requires type_edn_step::short(ch) == Some(letter),
    ensures type_edn_step::spelling(ch) == type_edn_step::Escape::Short(letter),
{
}

proof fn unlisted_controls_use_hex(ch: char)
    requires (ch as u32) < 32, type_edn_step::short(ch) is None,
    ensures type_edn_step::spelling(ch) is Hex,
{
}

proof fn only_matching_roles_are_checked(endpoint: Option<u64>, control_pool: bool)
    ensures (agent_step::route(endpoint, control_pool) is Refuse)
        <==> !agent_step::compatible(endpoint is Some, control_pool),
{
}

proof fn even_early_renewals_respect_the_floor(ttl: u128, early: bool)
    ensures agent_step::interval(ttl, early) >= 100_000_000,
{
}

proof fn the_four_i_forms_fold_together(pattern: char, text: char)
    ensures
        (like_step::mode(pattern, true) is FoldedI)
            <==> (pattern == 'I' || pattern == 'i' || pattern == 'İ' || pattern == 'ı'),
        like_step::i_form(pattern) && like_step::i_form(text)
            ==> like_step::mode(pattern, true) == like_step::mode(text, true),
        like_step::mode(pattern, false) is Literal,
{
}

proof fn a_control_endpoint_survives_admission(endpoint: u64)
    ensures agent_step::route(Some(endpoint), true) == agent_step::Admission::Endpoint(endpoint),
{
}

proof fn missing_service_evidence_distinguishes_foreign_cells(same: bool)
    ensures
        (enrollment_step::decision(same, None) is Unreachable) <==> same,
        (enrollment_step::decision(same, None) is Fenced) <==> !same,
{
}

proof fn a_saturated_age_still_records_an_observation(age: u128)
    requires age > u64::MAX,
    ensures
        enrollment_step::sample(Some(age)).1 == enrollment_step::sample(None).1,
        enrollment_step::sample(Some(age)).0 && !enrollment_step::sample(None).0,
{
}

proof fn a_delayed_reply_neither_revives_nor_backdates_the_cell(replaced: bool, serving: bool)
    ensures
        enrollment_step::replaced_after_spec(enrollment_step::replaced_after_spec(replaced, false), serving),
        !enrollment_step::refresh_serving_spec(serving, Some(false)),
{
}

proof fn only_a_failed_read_leaves_previous_coverage_in_place<T, E>(read: enrollment_step::CoverageRead<T, E>, cut: T)
    ensures
        (enrollment_step::replacement(read) is Err) <==> (read is Unavailable),
        (enrollment_step::replacement(read) == Ok(None)) <==> ((read is Missing) || (read is Invalid)),
        (enrollment_step::replacement(read) == Ok(Some(cut)))
            <==> (read == enrollment_step::CoverageRead::Verified(cut)),
{
}

proof fn cut_fields_have_one_source(cut: Option<enrollment_step::Cut>)
    ensures
        (enrollment_step::version(cut) is Some) <==> (enrollment_step::census(cut) is Some),
        (enrollment_step::erase(cut) is Some) ==> (enrollment_step::version(cut) is Some),
{
}

proof fn an_unknown_or_overflowing_age_never_looks_fresh(age: Option<u128>)
    requires age is None || age->Some_0 > u64::MAX,
    ensures enrollment_step::sample(age).1 == u64::MAX,
{
}

proof fn only_a_serving_generation_of_this_cell_writes(same: bool, serving: Option<bool>)
    ensures (enrollment_step::decision(same, serving) is Allow) <==> (same && serving == Some(true)),
{
}

proof fn an_absent_subject_is_unknown_in_every_space(ground: bool)
    ensures
        evaluation_step::allowed(true, false, ground),
        evaluation_step::unknown_result(evaluation_step::Subject::Absent) == Some(true),
{
}

proof fn either_empty_geometry_rules_out_distance(a: bool, b: bool)
    ensures evaluation_step::measurable(a, b) <==> !evaluation_step::absent(a, b),
{
}

}
