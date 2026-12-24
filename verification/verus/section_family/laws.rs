use crate::section_family::*;
use vstd::prelude::*;

verus! {

// A record whose objects must be stored is a publication, so it is never charged as other work.
proof fn stored_objects_are_published(family: SectionFamily)
    requires stored(family),
    ensures owed(family) is Flush,
{
}

// What lets the keepers release log changes no register, so it never makes another root owed.
proof fn a_flush_owes_no_root(family: SectionFamily)
    requires owed(family) is Flush,
    ensures keeps(family), !masks(family), !commits(family), !controls(family), !qualifies(family),
{
}

// A park moves the head by publications and cuts alone, and none of them changes an answer.
proof fn a_flush_changes_no_answer(family: SectionFamily)
    requires owed(family) is Flush,
    ensures silent(family),
{
}

// A restore, a history window, a census register and an inherited erase are never taken for RTDB's own work on files.
proof fn a_commit_beyond_an_erase_and_an_inherited_erase_change_answers(family: SectionFamily)
    requires commits(family) || family is LineageMask || family is EdepHeadRestore || family is TxBatch,
    ensures !silent(family),
{
}

// What needs its transaction, a batch and both forms of a restore are never passed over as a record that decides nothing,
// and all that a park or the upkeep of a root appends is.
proof fn a_decision_is_never_passed_over(family: SectionFamily)
    ensures
        typed_only(family) || family is Restored || family is EdepHeadRestore ==> !undecided(family),
        keeps(family) || controls(family) || owed(family) is Flush ==> undecided(family),
{
}

// A section that the first entry carries is neither a control record nor a mask.
proof fn a_birth_masks_nothing(family: SectionFamily)
    requires qualifies(family),
    ensures !controls(family), !masks(family), !keeps(family), owed(family) is Control,
{
}

// Two sections of one binding never carry the same number, so its digest says which section each part is.
proof fn a_number_names_one_section(a: BoundSection, b: BoundSection)
    requires number(a) == number(b),
    ensures a == b, 0 < number(a),
{
}

// What a binding holds is folded with its transaction or by the head itself, so no binding covers a mask or a publication.
proof fn a_binding_holds_no_mask(family: SectionFamily)
    requires bound_as(family) is Some,
    ensures !masks(family), !stored(family), !rereads(family), !(family is TxBatch),
{
}

} // verus!
