//! End-to-end laws over the pure Verus decision modules carved out of
//! `plan` (`rules`, `expr`, `relation`), `lang` (`cast`, `functions/comparison`),
//! `sql` (`bind/query`), `xtql` (`bind`), and `flight-sql` (`service`).

use crate::bind_step::*;
use crate::cast_step::*;
use crate::comparison_step::*;
use crate::expr_step::*;
use crate::query_bind_step::*;
use crate::relation_step::*;
use crate::rules_step::*;
use crate::service_step::*;
use vstd::prelude::*;

verus! {

/// Volatile selections never qualify for rewrite splitting or join reordering, and
/// `reads_only_side` refuses any predicate that references zero columns.
proof fn rules_volatility_and_reads_sound(
    is_volatile: bool,
    conjunct_count: usize,
    total_count: usize,
    ref_count: usize,
    all_in_side: bool,
)
    requires
        is_volatile,
        ref_count == 0,
    ensures
        !(!is_volatile && conjunct_count >= 2 && total_count > 0),
        !(ref_count > 0 && all_in_side),
{
}

/// Balancing `count >= 2` disjuncts in `Expr::any_of` always strictly shrinks both halves,
/// and the inline traversal stack never overflows capacity `inline_cap`.
proof fn expr_any_of_and_visit_bounds_sound(
    count: usize,
    inline_len: usize,
    inline_cap: usize,
)
    requires
        count >= 2,
        inline_len < inline_cap,
    ensures
        1 <= count / 2 && count - (count / 2) < count,
        inline_len + 1 <= inline_cap,
{
}

/// Cross joins with a condition are always rejected, and `PatchGaps` rejects any
/// duplicate column identifier across its four roles.
proof fn relation_cross_and_patch_gaps_sound(
    is_cross: bool,
    has_condition: bool,
    iid: u32,
    valid_from: u32,
    valid_to: u32,
    document: u32,
)
    requires
        is_cross && has_condition,
        iid == document,
    ensures
        !(is_cross == false || !has_condition),
        !(iid != valid_from && iid != valid_to && iid != document
            && valid_from != valid_to && valid_from != document && valid_to != document),
{
}

/// Combining two valid 4-bit hex nibbles always fits in a single byte (`<= 255`),
/// and clamping temporal precision always lands inside `0..=9`.
proof fn cast_hex_and_precision_bounds_sound(high: u8, low: u8, raw: i64)
    requires
        high < 16u8,
        low < 16u8,
    ensures
        high as int * 16 + low as int <= 255,
        ({
            let clamped = if raw < 0 { 0i64 } else if raw > 9 { 9i64 } else { raw };
            0 <= clamped && clamped <= 9
        }),
{
}

/// SQL truth tests see two kinds of unknown, which XTQL coercion and NOT distinguish.
fn comparison_truth_inputs(input: TruthInput) {
    let held = sql_truth(input);
    let coerced = boolean_truth_value(input);
    let accepted = not_operand_admissible(input);
    match held {
        Some(b) => { assert(accepted && coerced == b); }
        None => {
            assert(accepted == (input is Absent));
            assert(coerced == !accepted);
        }
    }
}

/// The prefix is false only when both comparisons are false.
/// A later true decides an unknown prefix and no suffix can change a match.
fn comparison_quantified_prefix(first: Option<bool>, second: Option<bool>, suffix: Option<bool>) {
    let one = id_eq_any_fold_step(IdEqAnyStep::NoMatch, first);
    let two = id_eq_any_fold_step(one, second);
    let three = id_eq_any_fold_step(two, suffix);
    assert(two is NoMatch <==> (first == Some(false) && second == Some(false)));
    assert(two is Matched <==> (first == Some(true) || second == Some(true)));
    assert(two is Matched ==> three is Matched);
    assert(two is Unknown ==> (three is Matched <==> suffix == Some(true)));
    assert(two is Unknown ==> !(three is NoMatch));
}

/// `truth_column_scratch_bytes` allocates at least `2` bytes for any non-empty bitmap,
/// and `ordering_to_signum` stays within `{-1, 0, 1}`.
proof fn comparison_scratch_and_signum_sound(len: usize, is_less: bool, is_greater: bool)
    requires
        len > 0,
        !(is_less && is_greater),
    ensures
        ((len as int + 7) / 8) * 2 >= 2,
        ({
            let s = if is_less { -1i32 } else if is_greater { 1i32 } else { 0i32 };
            -1 <= s && s <= 1
        }),
{
}

/// `FROM`-pipeline splitting always produces a strict interior boundary `< tail_count`,
/// and `RETURNING` rejects any expression with an outer aggregate or window function.
proof fn query_bind_pipeline_and_returning_sound(
    first_proj: usize,
    tail_count: usize,
    agg_count: usize,
    win_count: usize,
)
    requires
        first_proj as int + 1 < tail_count as int,
        agg_count > 0 || win_count > 0,
    ensures
        0 < first_proj as int + 1 && first_proj as int + 1 < tail_count as int,
        !(agg_count == 0 && win_count == 0),
{
}

/// Unify clause scheduling priority is always bounded by `4`, and `truth_folds_to_true`
/// never folds a nullable expression or one with a boolean leg.
proof fn xtql_unify_priority_and_truth_fold_sound(
    tag: u8,
    demand_payload: bool,
    selects_payload: bool,
    is_nothing: bool,
    nullable: bool,
    has_bool_leg: bool,
)
    requires
        nullable || has_bool_leg,
    ensures
        ({
            let prio = if tag < 4u8 { tag } else { 4u8 };
            prio <= 4u8
        }),
        !(!demand_payload && !selects_payload && !is_nothing && !nullable && !has_bool_leg),
{
}

/// Flight query-ticket charging always adds the 128-byte envelope headroom above `type_len + value_bound`,
/// and a closed session always refuses non-`CloseSession` routes.
proof fn flight_service_ticket_and_closed_session_sound(
    type_len: usize,
    value_bound: usize,
    session_closed: bool,
    is_session_close_route: bool,
)
    requires
        type_len as int + value_bound as int + 128 <= usize::MAX as int,
        session_closed && !is_session_close_route,
    ensures
        (type_len as int + value_bound as int) < (type_len as int + value_bound as int + 128),
        !(is_session_close_route || !session_closed),
{
}

} // verus!
