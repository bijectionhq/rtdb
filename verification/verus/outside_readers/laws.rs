//! One pass of an erase over a family: it takes nothing that a database outside reads, and it leaves no database inside out.
//!
//! The pass over the relatives of an ended issuer is the same pass (`erase_over`). The issuer itself is the only database that it
//! passes over, because its files that no relative reads go with its disposal.
//!
//! **Outside.** [`Family`] is about one object. A birth links two databases if its catalog names the object, and every reader of the
//! object is linked in this way, over any number of births, with a database that the walk starts from. The walk begins at the
//! databases that the erase covers. If it ends with a scope, it read everyone on each such path, so nobody who reads the object is
//! missing ([`a_finished_walk_takes_nothing_that_is_read`]).
//!
//! **Inside.** The pass settles only if each database was audited in this pass, or is not due since an earlier one
//! ([`a_settled_pass_leaves_nobody_out`]). One that joined during the pass is judged by the root that it was born on (area
//! `erase_joins`, `an_accepted_birth_is_clean`).
//!
//! Read and not proved:
//! - What the readings of one database say is true at their place, and the list of its births names every one whose catalog shares
//!   the object. That readings from different times add up is the order `in_order`, and `RTDB.System.Compose.BornFork` says why.
//! - A reader that comes after the walk takes a root that a database outside keeps, or descends from the issuer. The first reads only
//!   files that the walk found read, the second follows the successors.
//! - An audit that passed found no row of the erase in the roots that the database keeps, and an earlier pass did so through the
//!   root that it names as covered.

use crate::joins::pass_due;
use crate::outside_step::{Cut, Found, cut, is_open, noted};
use crate::reading_order::{Again, Named, Reading, as_read, everyone_was_read, in_order, onward};
use vstd::prelude::*;

verus! {

/// Who reads one object. A number stands for one database.
pub ghost struct Family {
    /// The second was born on a catalog of the first that names the object.
    pub bore: spec_fn(nat, nat) -> bool,
    /// Its roots name the object, or an attempt can still bear it with one that does.
    pub reads: spec_fn(nat) -> bool,
    /// The erase covers it.
    pub inside: spec_fn(nat) -> bool,
}

pub open spec fn linked(f: Family, one: nat, other: nat) -> bool { (f.bore)(one, other) || (f.bore)(other, one) }

pub open spec fn known(members: Seq<nat>, database: nat) -> bool {
    exists|i: int| 0 <= i < members.len() && #[trigger] members[i] == database
}

/// A way over births from a database that the walk knows.
pub open spec fn path(f: Family, members: Seq<nat>, way: Seq<nat>) -> bool {
    &&& way.len() > 0
    &&& known(members, way[0])
    &&& forall|k: int| 0 <= k && k + 1 < way.len() ==> linked(f, #[trigger] way[k], way[k + 1])
}

/// The walk knows everyone that a birth links with a database that it read. It follows the births of an object only until it finds
/// a reader outside, so this holds while none is found.
pub open spec fn listed(f: Family, members: Seq<nat>, readings: Seq<Option<Reading>>, found: Seq<Found>) -> bool {
    forall|i: int, other: nat| 0 <= i < members.len() && readings[i] is Some && !is_open(found[i]) && #[trigger] linked(f, members[i], other)
        ==> known(members, other)
}

/// Each answer is true, and `reached` is what the walk keeps of those that name objects.
pub open spec fn told(f: Family, members: Seq<nat>, found: Seq<Found>, reached: bool) -> bool {
    forall|i: int| #![trigger members[i]] 0 <= i < members.len() ==> match found[i] {
        Found::Covered { .. } => (f.inside)(members[i]),
        Found::Reads => (f.reads)(members[i]) ==> reached,
        Found::Unborn => true,
        Found::Ended => !(f.reads)(members[i]),
        // A database that a covered one can still bear counts as reading nothing, and the erase reaches it through that one.
        Found::ReadsNothing => (f.inside)(members[i]) || !(f.reads)(members[i]),
    }
}

proof fn everyone_on_the_way_is_known(
    f: Family, members: Seq<nat>, readings: Seq<Option<Reading>>, found: Seq<Found>, way: Seq<nat>, k: int,
)
    requires
        readings.len() == members.len(),
        found.len() == members.len(),
        everyone_was_read(readings),
        forall|i: int| 0 <= i < found.len() ==> !is_open(#[trigger] found[i]),
        listed(f, members, readings, found),
        path(f, members, way),
        0 <= k < way.len(),
    ensures known(members, way[k]),
    decreases k,
{
    if k > 0 {
        everyone_on_the_way_is_known(f, members, readings, found, way, k - 1);
        let i = choose|i: int| 0 <= i < members.len() && #[trigger] members[i] == way[k - 1];
        assert(readings[i] is Some);
        assert(!is_open(found[i]));
        assert(linked(f, way[k - 1], way[k - 1 + 1]));
        assert(linked(f, members[i], way[k]));
    }
}

/// **What is taken from an object is read by nobody outside.** `out` is `None` where the walk ends without a scope.
fn a_finished_walk_takes_nothing_that_is_read(
    Ghost(f): Ghost<Family>, Ghost(members): Ghost<Seq<nat>>, readings: &[Option<Reading>], named: &[Named], found: &[Found],
    reached: bool, whole: bool, pages: bool,
) -> (out: Option<Cut>)
    requires
        readings@.len() == members.len(),
        found@.len() == members.len(),
        forall|n: int| 0 <= n < named@.len() ==>
            (#[trigger] named@[n]).owner < readings@.len() && named@[n].child < readings@.len(),
        !reached ==> listed(f, members, readings@, found@),
        told(f, members, found@, reached),
    ensures
        out is Some ==> in_order(as_read(readings@), named@),
        (out matches Some(taken) && !(taken is Nothing)) ==> forall|way: Seq<nat>|
            #[trigger] path(f, members, way) && !(f.inside)(way.last()) ==> !(f.reads)(way.last()),
{
    let mut at: usize = 0;
    while at < found.len()
        invariant
            at <= found@.len(),
            forall|i: int| 0 <= i < at ==> !is_open(#[trigger] found@[i]),
        decreases found@.len() - at,
    {
        match noted(found[at]) {
            None => return None,
            Some(_) => {}
        }
        at += 1;
    }
    match onward(readings, named) {
        Again::Settled => {}
        _ => return None,
    }
    let taken = cut(reached, whole, pages);
    proof {
        if !(taken is Nothing) {
            assert(!reached);
            assert forall|way: Seq<nat>| #[trigger] path(f, members, way) && !(f.inside)(way.last()) implies !(f.reads)(way.last()) by {
                everyone_on_the_way_is_known(f, members, readings@, found@, way, way.len() - 1);
                let i = choose|i: int| 0 <= i < members.len() && #[trigger] members[i] == way[way.len() - 1];
                assert(!is_open(found@[i]));
            }
        }
    }
    Some(taken)
}

/// What a pass knows of one database that it has to answer for.
struct Relative<'a> {
    /// The root through which an earlier pass covered it.
    covered: Option<u64>,
    through: u64,
    /// Of each pending and each owed root, whether an audit judged it.
    judged: &'a [bool],
    /// This pass walked and audited it.
    walked: bool,
}

spec fn done_before(relative: Relative<'_>) -> bool {
    &&& relative.covered matches Some(covered) && covered >= relative.through
    &&& forall|i: int| 0 <= i < relative.judged@.len() ==> #[trigger] relative.judged@[i]
}

/// **A pass settles only if no database is left that can hold a row of the erase.**
fn a_settled_pass_leaves_nobody_out(Ghost(holds): Ghost<spec_fn(int) -> bool>, relatives: &[Relative<'_>], passed: bool) -> (settled: bool)
    requires
        forall|i: int| 0 <= i < relatives@.len() && passed && (#[trigger] relatives@[i]).walked ==> !holds(i),
        forall|i: int| 0 <= i < relatives@.len() && done_before(#[trigger] relatives@[i]) ==> !holds(i),
    ensures settled ==> forall|i: int| 0 <= i < relatives@.len() ==> !#[trigger] holds(i),
{
    let mut at: usize = 0;
    while at < relatives.len()
        invariant
            at <= relatives@.len(),
            forall|i: int| 0 <= i < relatives@.len() && passed && (#[trigger] relatives@[i]).walked ==> !holds(i),
            forall|i: int| 0 <= i < relatives@.len() && done_before(#[trigger] relatives@[i]) ==> !holds(i),
            forall|i: int| 0 <= i < at ==> !#[trigger] holds(i),
        decreases relatives@.len() - at,
    {
        let relative = &relatives[at];
        let due = pass_due(relative.covered, relative.through, relative.judged);
        if due && !(passed && relative.walked) { return false; }
        assert(!holds(at as int)) by {
            assert(relatives@[at as int].walked || done_before(relatives@[at as int]));
        }
        at += 1;
    }
    true
}

/// While a birth is open the walk gives no scope, so a pass over it takes nothing.
fn an_open_birth_takes_nothing(under_way: bool) {
    let unborn = noted(Found::Unborn);
    let skipped = noted(Found::Covered { under_way });
    assert(unborn is None);
    assert(under_way ==> skipped is None);
}

}
