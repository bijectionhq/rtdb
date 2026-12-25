use vstd::prelude::*;

use crate::{
    posting_step::{Found, told},
    recheck_step::{Due, Roll, all_again, enter, judged, leave, passed_by, standing, to_judge},
};

verus! {

/// A witness whose time has passed is judged, whatever came, left and was judged meanwhile.
pub(crate) fn a_passed_time_is_found(r: Roll, id: u64, due: Due, new: u64, gone: u64, later: Option<Due>, ordered: i64, lower: Option<i64>, woken: i64)
    requires standing(r), r.live@.contains(id), id != new, id != gone, passed_by(due, ordered, lower, woken),
{
    let mut r = r;
    judged(&mut r, id, Some(due));
    enter(&mut r, new);
    judged(&mut r, new, later);
    leave(&mut r, gone);
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    assert(r.of@.contains_key(id) && r.of@[id] == due);
    to_judge(&r, false, ordered, lower, woken, &mut found);
    assert(told(found, id));
}

/// A witness that no page has judged is judged by the next one, and so is every witness after all have to be judged again.
pub(crate) fn what_no_page_judged_is_found(r: Roll, id: u64, old: u64, other: u64, uncertain: bool)
    requires standing(r), r.live@.contains(old), id != other, old != other,
{
    let mut r = r;
    all_again(&mut r);
    enter(&mut r, id);
    judged(&mut r, other, None);
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    to_judge(&r, uncertain, 0, None, 0, &mut found);
    assert(r.fresh@.contains(id));
    assert(r.fresh@.contains(old));
    assert(told(found, id));
    assert(told(found, old));
}

}
