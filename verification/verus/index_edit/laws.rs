//! What the edits of one index leave, in a transaction and in the catalog.

use crate::index_change::{Change, change, renews};
use crate::index_step::{Edit, Standing, follows, run, standing};
use vstd::prelude::*;

verus! {

/// INDEX-EDIT-1: what a statement of the transaction reads is what a writer that runs the edits one after another commits.
/// `base` is the index of the name before the transaction, and `declared` has the index of each edit that declares one.
fn a_transaction_reads_what_it_commits(base: Option<u64>, edits: &Vec<Edit>, declared: &Vec<u64>) -> (out: (Option<u64>, Option<u64>))
    requires
        edits@.len() == declared@.len(),
    ensures
        out.0 == out.1,
{
    let read = match standing(edits.as_slice()) {
        Standing::Base => base,
        Standing::Dropped => None,
        Standing::Installed(at) => if at < declared.len() { Some(declared[at]) } else { None },
    };
    let mut committed = base;
    let mut at: usize = 0;
    while at < edits.len()
        invariant
            at <= edits@.len(),
            edits@.len() == declared@.len(),
            committed == left(base, edits@, declared@, at as int),
        decreases edits@.len() - at,
    {
        committed = match edits[at] {
            Edit::Install => Some(declared[at]),
            Edit::Drop => None,
            Edit::Prepare => committed,
        };
        at += 1;
    }
    proof { standing_is_left(base, edits@, declared@, edits@.len() as int); }
    (read, committed)
}

spec fn left(base: Option<u64>, edits: Seq<Edit>, declared: Seq<u64>, count: int) -> Option<u64>
    decreases count,
{
    if count <= 0 {
        base
    } else {
        match edits[count - 1] {
            Edit::Install => Some(declared[count - 1]),
            Edit::Drop => None,
            Edit::Prepare => left(base, edits, declared, count - 1),
        }
    }
}

proof fn standing_is_left(base: Option<u64>, edits: Seq<Edit>, declared: Seq<u64>, count: int)
    requires
        0 <= count <= edits.len() <= usize::MAX,
        edits.len() == declared.len(),
    ensures
        match run(edits, count) {
            Standing::Base => left(base, edits, declared, count) == base,
            Standing::Dropped => left(base, edits, declared, count) is None,
            Standing::Installed(at) => at < count && left(base, edits, declared, count) == Some(declared[at as int]),
        },
    decreases count,
{
    if count > 0 && edits[count - 1] is Prepare { standing_is_left(base, edits, declared, count - 1); }
}

/// INDEX-EDIT-3: a transaction that prepares an index and then drops or prepares the name again is refused.
fn a_preparation_is_not_lost(next: Edit) -> (out: bool)
    ensures
        out ==> next is Install,
{
    follows(Some(Edit::Prepare), next)
}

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
