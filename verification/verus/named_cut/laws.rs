use crate::coord::Cut;
use crate::named_cut::reach;
use vstd::prelude::*;

verus! {

/// Of all that the head folded up to its own version, a lookup reads what was set at or below the cut that it names.
pub(crate) proof fn a_lookup_reads_what_the_named_cut_holds(head: Cut, named: Cut, set_at: u64)
    requires named.database == head.database, named.version.0 <= head.version.0, set_at <= head.version.0,
    ensures set_at <= reach(head, named).version.0 <==> set_at <= named.version.0,
{
}

/// A later record is read at the head and below no cut under it.
pub(crate) proof fn only_the_head_reads_a_later_record(head: Cut, named: Cut, set_at: u64)
    requires named.database == head.database, named.version.0 <= head.version.0, head.version.0 < set_at,
    ensures set_at <= reach(head, named).version.0 <==> named == head,
{
}

}
