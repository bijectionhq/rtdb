use vstd::prelude::*;

use crate::production::{MemberStart, document_member, ordered};

verus! {

// lean-link: search_member = RTDB.Query.SearchMemberBounds.beginsBy
pub open spec fn begins_by(document: u32, member_start: u32) -> bool {
    member_start <= document
}

// LAW SEARCH-MEMBER-1.
pub(crate) fn document_uses_the_member_covering_its_offset(starts: &[MemberStart], doc: u32, expected: usize) -> (owner: usize)
    requires
        starts@.len() > 0, starts@[0].doc == 0, ordered(starts@),
        expected < starts@.len(),
        begins_by(doc, starts@[expected as int].doc),
        forall |i: int| (expected as int) < i < starts@.len() ==> !begins_by(doc, (#[trigger] starts@[i]).doc),
    ensures owner == expected,
{
    document_member(starts, doc)
}

} // verus!
