//! No answer without a configured right.

use std::collections::BTreeMap;

use vstd::prelude::*;

use crate::{grant_step::Grant, policy_step::deciding, set::RightSet};

verus! {

/// CONFIGURED-1: an account with an entry for `named` and a default without any right is admitted on another database for
/// nothing, and on its own only for rights that the entry holds. The map is built here, so no premise is left open.
fn an_unnamed_database_is_refused(named: String, entry: RightSet, nothing: RightSet, database: &str, needed: RightSet) -> (out: Grant)
    requires nothing.mask() == 0,
    ensures
        named@ != database@ ==> out is Refused,
        out is Whole ==> named@ == database@ && entry.covers(needed) && needed.mask() != 0,
{
    let ghost given = named;
    let mut entries: BTreeMap<String, RightSet> = BTreeMap::new();
    let _replaced = entries.insert(named, entry);
    proof {
        crate::text_order::texts_are_ordered();
        assert(entries@.contains_key(given));
    }
    let (_, grant) = deciding(&entries, &nothing, database);
    grant.grant(needed)
}

/// CONFIGURED-2: the entry of a database decides alone, so a default that gives more does not add to it.
fn a_wider_default_does_not_add(named: String, entry: RightSet, default: RightSet, database: &str, needed: RightSet) -> (out: Grant)
    requires named@ == database@,
    ensures out is Whole ==> entry.covers(needed),
{
    let ghost given = named;
    let mut entries: BTreeMap<String, RightSet> = BTreeMap::new();
    let _replaced = entries.insert(named, entry);
    proof {
        crate::text_order::texts_are_ordered();
        assert(entries@.contains_key(given));
    }
    let (_, grant) = deciding(&entries, &default, database);
    grant.grant(needed)
}

}
