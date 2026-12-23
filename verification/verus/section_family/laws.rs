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

// A section that the first entry carries is neither a control record nor a mask.
proof fn a_birth_masks_nothing(family: SectionFamily)
    requires qualifies(family),
    ensures !controls(family), !masks(family), !keeps(family), owed(family) is Control,
{
}

} // verus!
