//! A name of the recovery history under racing copies and retirements.

use crate::ship_step::*;
use vstd::prelude::*;

verus! {

/// A full chunk followed by one to sixteen records names two consecutive objects.
/// The same walk drives shipping and retirement, even at the last log position.
fn two_chunks(base: u64, end: u64) -> (out: Option<((u64, u64), (u64, u64))>)
    requires 0 < base, base + 16 <= end < base + 32,
    ensures out == Some(((base, (base + 15) as u64), ((base + 16) as u64, end))),
{
    let mut rest = extent(base, end, 32)?;
    let first = take_chunk(&mut rest)?;
    let last = take_chunk(&mut rest)?;
    let tail = take_chunk(&mut rest);
    assert(tail is None);
    Some((first, last))
}

/// Every accepted ordinal reads back as a position in the very extent retirement walks.
fn slot_in_retired_extent(first: u64, last: u64, count: usize, offset: usize, point: u64)
{
    let whole = exported(first, last, Some(first), Some(last), count);
    let placed = export_slot(first, offset, point);
    if offset < count && whole && placed {
        assert(first <= point <= last);
        assert(point == last <==> offset + 1 == count);
    }
}

/// Readback and the retirement plan agree on a name, even when the expected bytes equal a tombstone.
fn retirement_and_readback(length: usize, tag: u64, same: bool) {
    let present = payload(length);
    let read = stands(Some((!present, same)));
    let plan = retirement(Some((length, tag)));
    assert(plan is Already <==> read is Retired);
    assert(plan is Already ==> !(read is Shipped));
    assert(read is Shipped || read is Other ==> plan == Retirement::Replace(tag));
    let absent = retirement::<u64>(None);
    assert(absent is Create);
}

/// What stands under one name: nothing, an empty object, or a copy.
#[derive(Clone, Copy)]
pub enum Object {
    None,
    Empty,
    Copy(u64),
}

fn looked(object: Object, copy: u64) -> (out: Stands)
    ensures
        out is Nothing <==> object is None,
        out is Retired <==> object is Empty,
        out is Shipped <==> object == Object::Copy(copy),
{
    match object {
        Object::None => stands(None),
        Object::Empty => stands(Some((true, false))),
        Object::Copy(held) => stands(Some((false, held == copy))),
    }
}

/// A create of `copy` that arrives after the name was retired changes nothing and is not told as shipped. A create over an
/// empty place lands, and one over the same copy is told as shipped.
pub fn a_retired_name_takes_no_copy(object: Object, copy: u64) -> (out: (Object, bool))
    ensures
        object is Empty ==> out.0 is Empty && !out.1,
        out.1 ==> out.0 == Object::Copy(copy),
        object matches Object::Copy(held) ==> out.0 == object,
{
    match looked(object, copy) {
        Stands::Nothing => (Object::Copy(copy), true),
        Stands::Shipped => (object, true),
        Stands::Retired | Stands::Other => (object, false),
    }
}

}
