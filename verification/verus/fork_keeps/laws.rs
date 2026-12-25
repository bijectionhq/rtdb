//! A deletion never takes what a root of a living fork names.
//!
//! The object under judgment has one origin: the database that uploaded it. Every other database that ever named it was born
//! with it, on a catalog of a database that named it before. A walk that starts at any of them comes to the origin by the
//! births above it, and from there to every other one by the births below.
//!
//! Where each premise comes from, by reading:
//!
//! - [`inherited`]: a fork takes its files from its birth catalog alone, and `BranchProbes::birth_names` reads that catalog with the
//!   replacements that erases recorded. A page that is gone counts as one that may name the object (`birth_may_share`).
//! - [`every_birth_is_named`]: `lineage::incoming_birth_catalog` reads the owner from the register of the child, and
//!   `lineage::live_birth_catalogs` the children from the list of the owner. The list skips a child only when its birth is refused
//!   for good, or its register names another owner. The register of a database that forks are linked to stays
//!   ([`a_linked_fork_keeps_its_owner`]).
//! - [`nobody_read_names_it`]: `Reachability` answers with the first reader that it finds, by all roots that the register of the
//!   database protects, its open fork edges included.
//! - A replacement that an erase job stored is also named by files that a fork wrote after its birth. `Reachability::erase_reader`
//!   therefore starts a walk at every member that the job covers, and this law speaks of each of these walks alone.
//! - A fork without a root names nothing in this law. Its parent's edge keeps its files until its birth is decided
//!   ([`an_edge_goes_only_after_the_birth_is_decided`]), and `RTDB.System.Compose.BornFork` takes the order that `in_order` states.

use super::{
    membership::{Beginning, Fate, Finish, Membership, Spending},
    production::{Removal, removal_step},
    reading_order::{Again, Named, Reading, as_read, everyone_was_read, in_order, onward},
};
use vstd::prelude::*;

verus! {

/// What one database has to do with the object. The databases of a family stand in the order of their births.
pub ghost struct Database {
    /// A root of it names the object now, and counts.
    pub names: bool,
    /// It uploaded the object, or a root of it named it once.
    pub knew: bool,
    /// The owner of the catalog that it was born on, and whether that catalog names the object or may name it.
    pub born: Option<(int, bool)>,
}

pub open spec fn born_with_it(family: Seq<Database>, child: int, owner: int) -> bool {
    family[child].born == Some((owner, true))
}

pub open spec fn inherited(family: Seq<Database>, origin: int) -> bool {
    &&& 0 <= origin < family.len()
    &&& forall|m: int| 0 <= m < family.len() && (#[trigger] family[m]).names ==> family[m].knew
    &&& forall|m: int| 0 <= m < family.len() && m != origin && (#[trigger] family[m]).knew ==>
        exists|owner: int| 0 <= owner < m && #[trigger] born_with_it(family, m, owner) && family[owner].knew
}

/// The database `m` stands at some place of the walk.
pub open spec fn placed(places: Seq<int>, m: int) -> bool { exists|p: int| 0 <= p < places.len() && #[trigger] places[p] == m }

/// Of a database that was read, the walk names every birth with the object, whichever end of it was read.
pub open spec fn every_birth_is_named(family: Seq<Database>, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>) -> bool {
    forall|p: int, child: int, owner: int| 0 <= p < places.len() && readings[p] is Some && 0 <= child < family.len()
        && #[trigger] born_with_it(family, child, owner) && (#[trigger] places[p] == child || places[p] == owner)
        ==> exists|n: int| 0 <= n < named.len() && places[(#[trigger] named[n]).owner as int] == owner && places[named[n].child as int] == child
}

pub open spec fn nobody_read_names_it(family: Seq<Database>, places: Seq<int>, readings: Seq<Option<Reading>>) -> bool {
    forall|p: int| 0 <= p < places.len() && readings[p] is Some ==> !family[#[trigger] places[p]].names
}

pub open spec fn whole(family: Seq<Database>, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>) -> bool {
    &&& places.len() == readings.len()
    &&& forall|p: int| 0 <= p < places.len() ==> 0 <= #[trigger] places[p] < family.len()
    &&& forall|n: int| 0 <= n < named.len() ==> (#[trigger] named[n]).owner < readings.len() && named[n].child < readings.len()
    &&& every_birth_is_named(family, places, readings, named)
}

/// From a database that knew the object, the births above it lead to the origin.
proof fn up(family: Seq<Database>, origin: int, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>, m: int)
    requires
        inherited(family, origin), whole(family, places, readings, named), everyone_was_read(readings),
        0 <= m < family.len(), family[m].knew, placed(places, m),
    ensures placed(places, origin),
    decreases m,
{
    if m != origin {
        let owner = choose|owner: int| 0 <= owner < m && #[trigger] born_with_it(family, m, owner) && family[owner].knew;
        let p = choose|p: int| 0 <= p < places.len() && #[trigger] places[p] == m;
        assert(readings[p] is Some);
        assert(born_with_it(family, m, owner) && places[p] == m);
        let n = choose|n: int| 0 <= n < named.len() && places[(#[trigger] named[n]).owner as int] == owner && places[named[n].child as int] == m;
        assert(places[named[n].owner as int] == owner);
        up(family, origin, places, readings, named, owner);
    }
}

/// From the origin, the births below it lead to everyone who knew the object.
proof fn down(family: Seq<Database>, origin: int, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>, m: int)
    requires
        inherited(family, origin), whole(family, places, readings, named), everyone_was_read(readings),
        placed(places, origin), 0 <= m < family.len(), family[m].knew,
    ensures placed(places, m),
    decreases m,
{
    if m != origin {
        let owner = choose|owner: int| 0 <= owner < m && #[trigger] born_with_it(family, m, owner) && family[owner].knew;
        down(family, origin, places, readings, named, owner);
        let p = choose|p: int| 0 <= p < places.len() && #[trigger] places[p] == owner;
        assert(readings[p] is Some);
        assert(born_with_it(family, m, owner) && places[p] == owner);
        let n = choose|n: int| 0 <= n < named.len() && places[(#[trigger] named[n]).owner as int] == owner && places[named[n].child as int] == m;
        assert(places[named[n].child as int] == m);
    }
}

/// FORK-KEEPS-1: a walk that settled read everyone who ever knew the object. So what `removal_step` lets go, no root of any database
/// of the family names. The readings stand in the order that `BornFork` needs for a fork under way.
fn a_deletion_takes_nothing_that_a_fork_names(
    readings: &[Option<Reading>], named: &[Named], coverage_known: bool, unsettled: bool, unrooted_tail: bool, live_claim: bool,
    Ghost(family): Ghost<Seq<Database>>, Ghost(places): Ghost<Seq<int>>, Ghost(origin): Ghost<int>, Ghost(start): Ghost<int>,
) -> (gone: bool)
    requires
        inherited(family, origin), whole(family, places, readings@, named@), nobody_read_names_it(family, places, readings@),
        0 <= start < family.len(), family[start].knew, placed(places, start),
    ensures gone ==> {
        &&& forall|m: int| 0 <= m < family.len() ==> !(#[trigger] family[m]).names
        &&& in_order(as_read(readings@), named@)
        &&& coverage_known && !unsettled && !unrooted_tail && !live_claim
    },
{
    match onward(readings, named) {
        Again::Settled => {
            proof {
                up(family, origin, places, readings@, named@, start);
                assert forall|m: int| 0 <= m < family.len() implies !(#[trigger] family[m]).names by {
                    if family[m].names {
                        down(family, origin, places, readings@, named@, m);
                        let p = choose|p: int| 0 <= p < places.len() && #[trigger] places[p] == m;
                        assert(readings@[p] is Some);
                        assert(!family[places[p]].names);
                    }
                }
            }
            let nobody: Option<usize> = None;
            matches!(removal_step(coverage_known, unsettled, nobody, unrooted_tail, live_claim), Removal::Delete)
        }
        _ => false,
    }
}

/// FORK-KEEPS-2: from the link of a fork to the unlink that takes it off, the id of its owner is not spent, and the disposal of the owner
/// finds readers. So the list of births that leads to the fork stays.
fn a_linked_fork_keeps_its_owner(owner: Membership<u8, u8>, fork: u8, unlink: Option<u128>) -> (spent: bool)
    requires !owner.spent, owner.edit is None, owner.children < u64::MAX,
    ensures !spent,
{
    let Beginning::Begin(linking) = owner.begin(fork, false) else { return false; };
    let Some(linked) = linking.finish(Finish::Link) else { return false; };
    if linked.closes() { return true; }
    matches!(linked.spend(unlink), Spending::Spend(_))
}

/// FORK-KEEPS-3: the edge that keeps the files of a fork under way goes only once its birth is decided. A fork that has a root object is
/// then borne, so its own root keeps them.
fn an_edge_goes_only_after_the_birth_is_decided(fork: Membership<u8, u8>, rooted: bool, over: bool) -> (out: (bool, bool))
    requires !fork.spent, fork.birth is Open, fork.born is Some,
    ensures out.0 ==> rooted || over, out.0 && rooted ==> out.1,
{
    match fork.settle_birth(rooted, over) {
        Some(decided) => (decided.settles_edge(true), matches!(decided.birth, Fate::Borne)),
        None => (false, false),
    }
}

}
