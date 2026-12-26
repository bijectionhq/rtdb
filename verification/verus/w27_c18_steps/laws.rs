//! Consequences of combining the production decisions.

use crate::{basis_step, float_vectors_step, maintenance_step, placing_step, refresh_step, registry_step};
use vstd::prelude::*;

verus! {

proof fn renewal_never_consults_the_witness(refusal: bool, refused: bool, live: bool)
    ensures
        !(placing_step::route(refusal, refused, true, live) is Witness),
        (placing_step::route(refusal, refused, true, live) is Fenced) == (refusal && refused),
{
}

proof fn absent_is_distinct_from_zero<E>(error: E)
    ensures
        registry_step::result_of(registry_step::Reply::<E>::Missing)
            != registry_step::result_of(registry_step::Reply::<E>::Defined(0)),
        registry_step::result_of(registry_step::Reply::Failed(error)) is Err,
{
}

proof fn fixed_width_round_trips(rows: usize)
    requires float_vectors_step::fits(rows),
    ensures float_vectors_step::width_of(rows) matches Some(width) && width as int == rows,
{
}

proof fn distinct_legs_keep_distinct_tags(single: i8, double: i8)
    requires single != double,
    ensures float_vectors_step::tag_of(true, single, double) != float_vectors_step::tag_of(false, single, double),
{
}

proof fn publication_finishes_a_waiter<T>(value: T)
    ensures
        refresh_step::wake(false, Some(value)) == refresh_step::Progress::Return(value),
        refresh_step::wake(true, Some(value)) == refresh_step::Progress::<T>::Rejoin,
{
}

proof fn closing_ignores_the_invalid_code<C>(one: C, other: C, ended: C)
    ensures
        maintenance_step::notice(maintenance_step::Fault::<String>::Closed, one, ended)
            == maintenance_step::notice(maintenance_step::Fault::<String>::Closed, other, ended),
        maintenance_step::selected(maintenance_step::reason(maintenance_step::Fault::<String>::Closed), one, ended)
            == ended,
{
}

proof fn range_ignores_the_point_and_cut_ignores_the_default(at: i64, minimum: i64, cut: i64)
    ensures
        basis_step::clock_for(true, true, Some(at), minimum) == basis_step::clock_for(true, true, None, minimum),
        basis_step::system_for(Some(cut), true) == basis_step::system_for(Some(cut), false),
{
}

}
