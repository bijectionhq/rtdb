//! What the edits of one index leave, in the catalog.

use crate::index_change::{Change, change, renews};
use vstd::prelude::*;

verus! {

/// INDEX-EDIT-2: a catalog that takes each definition of a record as a change from the one before it holds the index of the
/// last definition. The first one is that of the records before.
fn the_catalog_has_the_last_definition(definitions: &Vec<Option<u64>>) -> (out: Option<u64>)
    requires
        definitions@.len() > 0,
    ensures
        out == definitions@.last(),
{
    let mut catalog = definitions[0];
    let mut at: usize = 1;
    while at < definitions.len()
        invariant
            1 <= at <= definitions@.len(),
            catalog == definitions@[at - 1],
        decreases definitions@.len() - at,
    {
        let was = definitions[at - 1];
        let next = definitions[at];
        let same = match next {
            Some(next) => Some(match was { Some(was) => was == next, None => false }),
            None => None,
        };
        catalog = match change(was.is_some(), same) {
            Change::Keep => catalog,
            Change::Install => next,
            Change::Drop => None,
        };
        at += 1;
    }
    catalog
}

/// INDEX-EDIT-4: a record gives a table a fresh oid exactly when its definitions, each in a record of its own, would have given
/// it one. `dropped` says of each definition whether it drops the table, and begins with the one before the record.
fn a_record_renews_as_its_definitions_would(dropped: &Vec<bool>) -> (out: bool)
    requires
        dropped@.len() > 0,
    ensures
        out == exists|i: int| 0 < i < dropped@.len() && dropped@[i - 1] && !#[trigger] dropped@[i],
{
    let mut renewed = false;
    let mut at: usize = 1;
    while at < dropped.len()
        invariant
            1 <= at <= dropped@.len(),
            renewed == exists|i: int| 0 < i < at && dropped@[i - 1] && !#[trigger] dropped@[i],
        decreases dropped@.len() - at,
    {
        if renews(dropped[at - 1], dropped[at]) {
            renewed = true;
            proof { assert(dropped@[at - 1] && !dropped@[at as int]); }
        }
        at += 1;
    }
    renewed
}

}
