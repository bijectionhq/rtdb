// What the callers of an identity, a table name and a placement class rely on.

use crate::entity::{EntityId, TypedRange, handle_of, identity_of};
use crate::handle::tag;
use crate::iid::{Iid, IidFault};
use crate::lex::{before_is_precedes, precedes};
use crate::placement_class::PlacementClass;
use crate::table::{RETENTION_HOLD_NAME, RETENTION_HOLD_SCHEMA, TableRef, survives_restore};
use vstd::{prelude::*, utf8::encode_utf8};

verus! {

// LAW: the range from tag 2 to tag 3 holds every integer id and no other id.
pub fn a_range_over_one_tag_holds_one_type(id: &EntityId) -> (out: bool)
    ensures out == (*id is Integer),
{
    let mut start = Vec::new();
    start.push(2u8);
    let mut end = Vec::new();
    end.push(3u8);
    proof {
        let handle = handle_of(*id);
        reveal_with_fuel(precedes, 3);
        assert(start@ =~= seq![2u8]);
        assert(end@ =~= seq![3u8]);
        before_is_precedes(start@, end@);
        before_is_precedes(handle, start@);
        before_is_precedes(handle, end@);
        assert(handle[0] == tag(identity_of(*id)));
        assert(handle.len() > 0);
    }
    match TypedRange::stated(start, Some(end)) {
        Ok(range) => range.contains(id),
        Err(_) => {
            proof { assert(false); }
            false
        }
    }
}

// LAW: the iid of a placed row reads back from its bytes, and says its place and the row's own bytes.
pub fn a_placed_iid_reads_back(place: [u8; 4], home: &Iid) -> (out: Result<Iid, IidFault>)
    ensures
        out matches Ok(iid) && iid.0@.subrange(0, 4) == place@ && iid.0@.subrange(4, 16) == home.0@.subrange(0, 12),
{
    let stated = Iid::placed(place, home);
    let out = Iid::exactly(stated.as_bytes());
    proof {
        assert(stated.0@.subrange(0, 4) =~= place@);
        assert(stated.0@.subrange(4, 16) =~= home.0@.subrange(0, 12));
    }
    out
}

// LAW: every index table of the held copies survives a restore.
pub fn an_index_of_the_held_copies_survives(table: &TableRef, index: Ghost<Seq<u8>>) -> (out: bool)
    requires
        table.schema@ == RETENTION_HOLD_SCHEMA@,
        encode_utf8(table.table@) == encode_utf8(RETENTION_HOLD_NAME@) + seq![36u8] + index@,
    ensures out,
{
    survives_restore(table)
}

// LAW: the catalog takes every class that a statement may declare.
pub fn the_catalog_takes_a_declared_class(class: &PlacementClass) -> (out: (bool, bool))
    ensures out.0 ==> out.1,
{
    let stated = match class.declarable() { Ok(_) => true, Err(_) => false };
    let taken = match class.declarable_in_catalog() { Ok(_) => true, Err(_) => false };
    (stated, taken)
}

}
