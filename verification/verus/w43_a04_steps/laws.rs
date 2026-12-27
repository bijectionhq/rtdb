//! Agreement between catalog publication and restore, and the cut held across suspension.

use crate::records_w43_step::{Header, Shape, edit, records};
use crate::standing_w43_step::{ServiceCut, closure};
use vstd::prelude::*;

verus! {

/// After a header change, only a write can supply a standalone record to restore.
proof fn changed_header_has_one_record_iff_written(before: Header, after: Header)
    requires before != after,
    ensures
        !(edit(before, after) is Keep),
        (edit(before, after) is Remove) == after.empty,
        (records(Shape {
            through: !after.empty, floor: !after.empty, erased_count: !after.empty,
            tables: 0, marks: 0, series: 0, events: 0, times: 0,
        }) == 1) == (edit(before, after) is Write),
        edit(after, after) is Keep,
{
}

/// A partial header still excludes all five kinds of payload at its address.
proof fn header_excludes_payload(s: Shape)
    requires s.floor || s.erased_count || s.through, records(s) == 1,
    ensures s.tables == 0, s.marks == 0, s.series == 0, s.events == 0, s.times == 0,
{
}

proof fn parking_keeps_the_closing_cut<T>(cut: T)
    ensures
        closure(ServiceCut::Suspending { cut }) == closure(ServiceCut::Suspended { fence: cut }),
        closure(ServiceCut::Suspended { fence: cut }) == Some(cut),
        closure::<T>(ServiceCut::Resuming) is None,
{
}

}
