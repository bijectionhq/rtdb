//! Which columns of a stored page a projection takes, and where each of them stands in the page that it gives.
//!
//! A [`Step`] says how a column is read. The walk over the descriptors of a page and the schema of the page that comes out
//! take the same steps, so a value never stands under the name of another column.
//! `verification/verus/projection_step` mounts this file.

#![allow(unexpected_cfgs)]

use crate::batch::event_columns::EventColumn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a projection reads one column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Step {
    /// Whole, with all that lies below it.
    Keep,
    /// Not at all.
    Skip,
    /// The operations of an event page, of whose puts only the named fields are read.
    Operations,
    /// The documents of the puts.
    PutFields,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The step of a column that lies in one with the step `parent`.
pub open spec fn below(parent: Step, put_struct: bool, named: bool) -> Step {
    match parent {
        Step::Keep => Step::Keep,
        Step::Skip => Step::Skip,
        Step::Operations => if put_struct { Step::PutFields } else { Step::Keep },
        Step::PutFields => if named { Step::Keep } else { Step::Skip },
    }
}

/// The places of the first `count` columns that are read, in the order of the file.
#[verifier::opaque]
pub open spec fn kept_of(steps: Seq<Step>, count: int) -> Seq<usize>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else if steps[count - 1] is Skip { kept_of(steps, count - 1) }
    else { kept_of(steps, count - 1).push((count - 1) as usize) }
}

/// Those of the first `count` wanted columns that are read, in the order in which they were asked for.
#[verifier::opaque]
pub open spec fn read_of(steps: Seq<Step>, wanted: Seq<usize>, count: int) -> Seq<usize>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else if steps[wanted[count - 1] as int] is Skip { read_of(steps, wanted, count - 1) }
    else { read_of(steps, wanted, count - 1).push(wanted[count - 1]) }
}

/// A column that is read stands behind the ones in front of it that are read.
pub proof fn a_kept_column_is_found(steps: Seq<Step>, at: int, count: int)
    requires 0 <= at < count <= usize::MAX, !(steps[at] is Skip),
    ensures kept_of(steps, at).len() < kept_of(steps, count).len(), kept_of(steps, count)[kept_of(steps, at).len() as int] == at,
    decreases count,
{
    reveal(kept_of);
    if at < count - 1 { a_kept_column_is_found(steps, at, count - 1); }
}

}

/// The step of a column of the file. A projection to ids takes the ids alone, and any other narrows the operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ids_only ==> out == if column is Iid { Step::Keep } else { Step::Skip },
    !ids_only ==> out == if column is Op && union { Step::Operations } else { Step::Keep },
))]
pub fn root_step(ids_only: bool, column: EventColumn, union: bool) -> Step {
    match (ids_only, column) {
        (true, EventColumn::Iid) => Step::Keep,
        (true, _) => Step::Skip,
        (false, EventColumn::Op) => if union { Step::Operations } else { Step::Keep },
        (false, _) => Step::Keep,
    }
}

/// The step of a column for a reader of events, who takes the columns that an event has and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> column is Other || column is KeyCheck || column is EventOrdinal,
    out is Operations <==> column is Op,
    !(out is PutFields),
))]
pub fn event_step(column: EventColumn) -> Step {
    match column {
        EventColumn::Op => Step::Operations,
        EventColumn::Other | EventColumn::KeyCheck | EventColumn::EventOrdinal => Step::Skip,
        EventColumn::Iid | EventColumn::SystemFrom | EventColumn::ValidFrom | EventColumn::ValidTo | EventColumn::Recency
            | EventColumn::EntityKey | EventColumn::CommitPosition | EventColumn::Origin | EventColumn::EventPosition
            | EventColumn::Units | EventColumn::RetryHorizon => Step::Keep,
    }
}

/// The step of a column in one with the step `parent`. `put_struct`: it is the document of a put. `named`: it was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == below(parent, put_struct, named)))]
pub fn child_step(parent: Step, put_struct: bool, named: bool) -> Step {
    match parent {
        Step::Keep => Step::Keep,
        Step::Skip => Step::Skip,
        Step::Operations => if put_struct { Step::PutFields } else { Step::Keep },
        Step::PutFields => if named { Step::Keep } else { Step::Skip },
    }
}

/// A projected event always carries its identity, even when no payload field was requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "_id"@ || (exists|i: int| 0 <= i < columns@.len() && (#[trigger] columns@[i])@ == name@)
        { Step::Keep } else { Step::Skip },
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the column index.")]
pub(super) fn event_field(name: &str, columns: &[String]) -> Step {
    let put = child_step(Step::Operations, true, false);
    if name == "_id" { return child_step(put, false, true); }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            put is PutFields,
            name@ != "_id"@,
            at <= columns@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] columns@[i])@ != name@,
        decreases columns@.len() - at,
    ))]
    while at < columns.len() {
        if columns[at].as_str() == name {
            #[cfg(verus_keep_ghost)]
            proof! { assert(columns@[at as int]@ == name@); }
            return child_step(put, false, true);
        }
        at += 1;
    }
    child_step(put, false, false)
}

/// Only a projection of every root column can omit the file positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if positions@.len() == width { None } else { Some(positions) },
))]
pub(super) fn source_positions(positions: &[usize], width: usize) -> Option<&[usize]> {
    if positions.len() == width { None } else { Some(positions) }
}

/// The places of the columns that are read, in the order of the file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == kept_of(steps@, steps@.len() as int)))]
pub fn kept(steps: &[Step]) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::new();
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= kept_of(steps@, 0)) by { reveal(kept_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= steps@.len(), out@ == kept_of(steps@, at as int),
        decreases steps@.len() - at,
    ))]
    while at < steps.len() {
        if !matches!(steps[at], Step::Skip) { out.push(at); }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= kept_of(steps@, at as int)) by { reveal(kept_of); } }
    }
    out
}

/// Where each wanted column stands among the ones that are read. A wanted column that is not read has no place, and the
/// others keep their order. `None` where the file does not have a wanted column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> forall|at: int| 0 <= at < wanted@.len() ==> #[trigger] wanted@[at] < steps@.len(),
    out matches Some(places) ==> {
        let (kept, read) = (kept_of(steps@, steps@.len() as int), read_of(steps@, wanted@, wanted@.len() as int));
        places@.len() == read.len()
            && forall|at: int| 0 <= at < read.len() ==> #[trigger] places@[at] < kept.len() && kept[places@[at] as int] == read[at]
    },
))]
pub fn asked(steps: &[Step], wanted: &[usize]) -> Option<Vec<usize>> {
    let mut before: Vec<usize> = Vec::new();
    let mut count = 0usize;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(kept_of(steps@, 0).len() == 0) by { reveal(kept_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= steps@.len(), before@.len() == at, count <= at, count == kept_of(steps@, at as int).len(),
            forall|column: int| 0 <= column < at ==> #[trigger] before@[column] == kept_of(steps@, column).len(),
        decreases steps@.len() - at,
    ))]
    while at < steps.len() {
        before.push(count);
        if !matches!(steps[at], Step::Skip) { count += 1; }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(count == kept_of(steps@, at as int).len()) by { reveal(kept_of); } }
    }
    let mut places: Vec<usize> = Vec::new();
    let mut next = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost kept = kept_of(steps@, steps@.len() as int); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(read_of(steps@, wanted@, 0).len() == 0) by { reveal(read_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= wanted@.len(), before@.len() == steps@.len(), steps@.len() <= usize::MAX,
            kept == kept_of(steps@, steps@.len() as int),
            forall|column: int| 0 <= column < steps@.len() ==> #[trigger] before@[column] == kept_of(steps@, column).len(),
            forall|at: int| 0 <= at < next ==> #[trigger] wanted@[at] < steps@.len(),
            places@.len() == read_of(steps@, wanted@, next as int).len(),
            forall|at: int| 0 <= at < places@.len() ==> #[trigger] places@[at] < kept.len()
                && kept[places@[at] as int] == read_of(steps@, wanted@, next as int)[at],
        decreases wanted@.len() - next,
    ))]
    while next < wanted.len() {
        let column = wanted[next];
        if column >= steps.len() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { reveal(read_of); }
        if !matches!(steps[column], Step::Skip) {
            #[cfg(verus_keep_ghost)]
            proof! { a_kept_column_is_found(steps@, column as int, steps@.len() as int); }
            places.push(before[column]);
        }
        next += 1;
    }
    Some(places)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn event_projection_keeps_delete_units_and_retry_horizons_outside_the_document() {
        assert_eq!(event_step(EventColumn::Units), Step::Keep);
        assert_eq!(event_step(EventColumn::RetryHorizon), Step::Keep);
        assert_eq!(event_step(EventColumn::Other), Step::Skip);
    }

    #[test]
    fn event_fields_keep_the_identity_and_only_exact_names() {
        let columns = ["body".to_owned(), "tail".to_owned(), "body".to_owned()];
        assert_eq!(event_field("_id", &[]), Step::Keep);
        assert_eq!(event_field("_id2", &columns), Step::Skip);
        assert_eq!(event_field("bod", &columns), Step::Skip);
        assert_eq!(event_field("tail", &columns), Step::Keep);
        assert_eq!(source_positions(&[0, 1], 2), None);
        assert_eq!(source_positions(&[0, 2], 3), Some([0, 2].as_slice()));
        assert_eq!(source_positions(&[], 3), Some([].as_slice()));
    }

    #[test]
    fn wanted_columns_keep_the_order_in_which_they_were_asked_for() {
        let steps = [Step::Keep, Step::Skip, Step::Operations, Step::Keep];
        assert_eq!(kept(&steps), [0, 2, 3]);
        assert_eq!(asked(&steps, &[3, 0, 1, 3]), Some(vec![2, 0, 2]));
        assert_eq!(asked(&steps, &[4]), None);
    }

    #[test]
    fn a_field_of_a_put_that_was_not_named_is_not_read_and_nothing_below_it_is() {
        let put = child_step(Step::Operations, true, false);
        assert_eq!((child_step(put, false, true), child_step(put, false, false)), (Step::Keep, Step::Skip));
        assert_eq!((child_step(Step::Skip, true, true), child_step(Step::Operations, false, false)), (Step::Skip, Step::Keep));
    }
}
