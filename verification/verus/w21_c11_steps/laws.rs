//! Composition of the production decisions at their boundary cases.

use crate::{
    authority_step, columnar_step, database_secret_step, domain_step, partner_node_step,
};
use vstd::prelude::*;

verus! {

fn a_region_is_selected_exactly_when_represented(
    region: &[u8], left: (&[u8], (u128, u64)), right: (&[u8], (u128, u64)),
) {
    let chosen = authority_step::local_key(region, left, right);
    assert((chosen is Some) == ((left.0@ =~= region@) || (right.0@ =~= region@)));
    if let Some(key) = chosen {
        let listed = authority_step::regional_member(left, right, (region, key));
        assert(listed);
    }
}

proof fn a_refusal_survives_read_back<T, E>(error: E, held: Option<T>)
    ensures
        database_secret_step::delivered(database_secret_step::completed(Err(error), held))
            == Err(error),
{
}

proof fn the_winning_key_survives_read_back<T>(key: T)
    ensures
        database_secret_step::delivered(database_secret_step::completed::<T, ()>(Ok(()), Some(key)))
            == Ok(Some(key)),
{
}

proof fn physical_filters_commute<T>(extension: bool, null: bool, cell: T)
    ensures
        (match columnar_step::bare(extension, cell) {
            Some(value) => columnar_step::present(null, value),
            None => None,
        }) == (match columnar_step::present(null, cell) {
            Some(value) => columnar_step::bare(extension, value),
            None => None,
        }),
{
}

proof fn a_certificate_refusal_cannot_confirm_birth(integrity: bool, error: u64)
    ensures ({
        let answer = partner_node_step::Reply::<u64, u64, u64, u64, u64, u64>::Certificate(
            Err(partner_node_step::classified(integrity, error)),
        );
        partner_node_step::take_born(answer) is None
            && partner_node_step::take_certificate(answer) == Some(Err(partner_node_step::classified(integrity, error)))
    }),
{
}

proof fn spending_is_distinct_from_releasing(spent: bool)
    ensures ({
        let answer = partner_node_step::Reply::<u64, u64, u64, u64, u64, u64>::Spent(spent);
        partner_node_step::take_spent(answer) == Some(spent)
            && partner_node_step::take_given_up(answer) is None
    }),
{
}

proof fn the_default_ledger_also_fits_as_a_stated_budget(memory: u64, cap: u64)
    ensures
        domain_step::ledger_fits(memory, domain_step::ledger_default(memory, cap)),
        domain_step::ledger_default(memory, cap) <= cap,
{
}

}
