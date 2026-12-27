//! Fold a page into the file's retry summary. Stop on the first invalid
//! receipt so an incomplete summary cannot be published.

#![allow(unexpected_cfgs)]

use {rtdb_domain::retry_identity::earlier_horizon, rtdb_value::timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use {rtdb_domain::retry_identity::reached, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Rows<E> = Seq<Result<Option<Timestamp>, E>>;

pub(super) open spec fn observations<E, Read: Fn(usize) -> Result<Option<Timestamp>, E>>(
    read: Read, rows: Rows<E>,
) -> bool {
    &&& forall|i: usize| i < rows.len() ==> #[trigger] call_requires(read, (i,))
    &&& forall|i: usize, reply: Result<Option<Timestamp>, E>| i < rows.len()
        && #[trigger] call_ensures(read, (i,), reply) ==> reply == rows[i as int]
}

pub(super) open spec fn checked<E>(rows: Rows<E>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] rows[i] is Ok
}

pub(super) open spec fn due<E>(rows: Rows<E>, end: int, floor: Option<Timestamp>) -> bool {
    exists|i: int| 0 <= i < end && (#[trigger] rows[i] matches Ok(h) && reached(h, floor))
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < count ==> #[trigger] call_requires(read, (i,)),
    ensures
        forall|rows: Rows<E>| rows.len() == count && #[trigger] observations(read, rows) ==> {
            &&& out is Ok <==> checked(rows, count as int)
            &&& out matches Ok(h) ==> forall|w: Option<Timestamp>| #[trigger] reached(h, w)
                == (reached(prior, w) || due(rows, count as int, w))
            &&& out matches Err(e) ==> exists|i: int| 0 <= i < count
                && #[trigger] rows[i] == Err(e) && checked(rows, i)
        },
))]
pub(super) fn observe<E, Read: Fn(usize) -> Result<Option<Timestamp>, E>>(
    prior: Option<Timestamp>, count: usize, read: Read,
) -> Result<Option<Timestamp>, E> {
    let mut at = 0;
    let mut summary = prior;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            forall|i: usize| i < count ==> #[trigger] call_requires(read, (i,)),
            forall|rows: Rows<E>| rows.len() == count && #[trigger] observations(read, rows) ==> {
                &&& checked(rows, at as int)
                &&& forall|w: Option<Timestamp>| #[trigger] reached(summary, w)
                    == (reached(prior, w) || due(rows, at as int, w))
            },
        decreases count - at,
    ))]
    while at < count {
        let next = read(at)?;
        summary = earlier_horizon(summary, next);
        at += 1;
    }
    Ok(summary)
}
