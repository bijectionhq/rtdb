//! What a caller of Publish may rest on after a failure.

use crate::{act::Outcome, error::{Kind, OutcomeEffect}, publication_told::*};
use vstd::prelude::*;

verus! {

/// A lookup that read no release leaves the key open: an absent or expired record, a store or a log that did not answer, and
/// a writer that is elsewhere.
fn a_lookup_without_a_release_leaves_the_key_open(kind: &Kind, detail: Option<crate::public::Detail>)
{
    let effect = after_release_lookup(kind, detail).effect();
    assert(*kind is NotFound || *kind is Unavailable || *kind is Fault || *kind is Interrupted || *kind is Route
        ==> effect is MayHaveApplied);
}

/// A refusal of a writer that a successor replaced leaves the key open: the successor may have the decision.
fn a_replaced_writer_leaves_the_key_open(kind: &Kind, detail: Option<crate::public::Detail>, rechecked: bool)
{
    let effect = after_order(kind, detail, rechecked).effect();
    let stale = crate::public::WRITER_EPOCH_STALE;
    assert(*kind matches Kind::Conflict(conflict) && (conflict is Fenced || (conflict is Conflict && detail == Some(stale))) ==> effect is MayHaveApplied);
    assert(rechecked ==> effect is MayHaveApplied);
}

/// The run hears that nothing was done only of a failure whose kind excludes that it was.
fn a_failure_is_final_only_by_its_kind(kind: &Kind)
{
    let told: Outcome<(), (), ()> = failed(kind.effect(), ());
    assert(told is NotDone ==> !kind.may_have_applied());
    assert(kind.may_have_applied() ==> told is Unknown);
}

}
