//! A deletion never takes what a root of a living fork names.
//!
//! The object under judgment has one origin: the database that uploaded it. Every other database that ever named it was born
//! with it, on a catalog of a database that named it before. A walk that starts at any of them comes to the origin by the
//! births above it, and from there to every other one by the births below.
//!
//! Where each premise comes from. The functions named with a contract are the shipped ones, mounted here:
//!
//! - [`inherited`]: a fork takes its files from its birth catalog alone, and `BranchProbes::birth_names` reads that catalog with the
//!   replacements that erases recorded. A page that is gone counts as one that may name the object (`Walked::may_hold`).
//! - [`every_birth_is_named`] follows from the contracts of [`below`] and [`above`]
//!   ([`a_walk_that_follows_the_records_names_every_birth`]), if no birth lost two records that stand for each other
//!   ([`one_record_is_lost_at_most`]) and the loops ask and follow ([`the_walk_follows`]). By reading:
//!   `lineage::live_birth_catalogs` asks [`below`] about each child in the references and in the list of children, and
//!   `lineage::incoming_birth` refuses where [`above`] says that the register is lost, so that database is not read. The register
//!   of a database that forks are linked to stays ([`a_linked_fork_keeps_its_owner`]).
//! - [`nobody_read_names_it`]: `Reachability` answers with the first reader that it finds. It asks all roots that the register of
//!   the database protects, except where the contract of `counted_roots::counted` sets the database aside, and its open fork edges.
//! - A replacement that an erase job stored is also named by files that a fork wrote after its birth. `Reachability::erase_reader`
//!   therefore starts a walk at every member that the job covers, and this law speaks of each of these walks alone.
//! - A fork without a root names nothing in this law. Its parent's edge keeps its files until its birth is decided
//!   ([`an_edge_goes_only_after_the_birth_is_decided`]), and `RTDB.System.Compose.BornFork` takes the order that `in_order` states.

use super::{
    birth_edge::{Above, Below, Recorded, above, below, heard_below, lost_register},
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

/// The walk names the birth of `child` on the catalog of `owner`.
pub open spec fn is_named(places: Seq<int>, named: Seq<Named>, owner: int, child: int) -> bool {
    exists|n: int| 0 <= n < named.len() && places[(#[trigger] named[n]).owner as int] == owner && places[named[n].child as int] == child
}

/// Of a database that was read, the walk names every birth with the object, whichever end of it was read.
pub open spec fn every_birth_is_named(family: Seq<Database>, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>) -> bool {
    forall|p: int, child: int, owner: int| 0 <= p < places.len() && readings[p] is Some && 0 <= child < family.len()
        && #[trigger] born_with_it(family, child, owner) && (#[trigger] places[p] == child || places[p] == owner)
        ==> is_named(places, named, owner, child)
}

/// What storage holds of one birth when the walk reads it. A root of a catalog is told here by the database that owns it.
pub ghost struct Records {
    pub recorded: Recorded<int>,
    /// The birth record says that another database bore the child.
    pub member: bool,
    /// A root object of the child is stored.
    pub rooted: bool,
    /// The register of the child leads to the owner.
    pub linked: bool,
    /// The reference under the owner.
    pub written: Option<int>,
    /// The child stands in the owner's list of children.
    pub listed: bool,
}

/// The records that are left speak of a birth on a catalog of `owner` that is not over.
pub open spec fn tells_of(records: Records, owner: int) -> bool {
    &&& !records.recorded.over
    &&& (records.recorded.born ==> records.recorded.borrowed == Some(owner) && records.linked)
    &&& (records.written matches Some(root) ==> root == owner)
}

/// The reference and the list entry are not both lost, nor the register and the birth record.
pub open spec fn one_record_is_lost_at_most(records: Records) -> bool {
    &&& records.written is Some || records.listed
    &&& records.recorded.born || (records.member && records.rooted)
}

pub open spec fn births_are_told(family: Seq<Database>, records: spec_fn(int) -> Records) -> bool {
    forall|child: int, owner: int| 0 <= child < family.len() && #[trigger] born_with_it(family, child, owner)
        ==> tells_of(records(child), owner) && one_record_is_lost_at_most(records(child))
}

/// Whoever was read had each child that a record leads to judged by [`below`], and itself by [`above`], and the walk went where they
/// said. A database whose register is lost was not read.
pub open spec fn the_walk_follows(
    family: Seq<Database>, records: spec_fn(int) -> Records, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>,
) -> bool {
    forall|p: int, child: int, owner: int| 0 <= p < places.len() && readings[p] is Some && 0 <= child < family.len()
        && #[trigger] born_with_it(family, child, owner) ==> {
        let told = records(child);
        &&& (#[trigger] places[p] == owner && (told.written is Some || told.listed)
            && heard_below(told.recorded, told.linked, told.written, told.listed) ==> is_named(places, named, owner, child))
        &&& (places[p] == child ==> !lost_register(told.recorded, told.member, told.rooted)
            && (told.recorded.born && told.recorded.borrowed == Some(owner) ==> is_named(places, named, owner, child)))
    }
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

/// FORK-KEEPS-4: a walk that goes where the records lead names every birth of whoever it read, also of a birth that lost a record.
proof fn a_walk_that_follows_the_records_names_every_birth(
    family: Seq<Database>, records: spec_fn(int) -> Records, places: Seq<int>, readings: Seq<Option<Reading>>, named: Seq<Named>,
)
    requires births_are_told(family, records), the_walk_follows(family, records, places, readings, named),
    ensures every_birth_is_named(family, places, readings, named),
{
    assert forall|p: int, child: int, owner: int| 0 <= p < places.len() && readings[p] is Some && 0 <= child < family.len()
        && #[trigger] born_with_it(family, child, owner) && (#[trigger] places[p] == child || places[p] == owner)
        implies is_named(places, named, owner, child) by {
        let told = records(child);
        assert(tells_of(told, owner));
        assert(one_record_is_lost_at_most(told));
        if places[p] == owner {
            assert(told.written is Some || told.listed);
        } else {
            assert(!lost_register(told.recorded, told.member, told.rooted));
            assert(told.recorded.born);
        }
    }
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
        assert(is_named(places, named, owner, m));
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
        assert(is_named(places, named, owner, m));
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

/// The record that a birth lost.
pub enum Missing { Nothing, Register, Reference, ListEntry, BirthRecord }

/// FORK-KEEPS-5: a birth that lost any one of its records is told from both ends. The owner hears of the child, and the child either names
/// the owner or is refused. No other catalog is ever named. `linked` is what a reader says of a register that is lost.
fn a_birth_that_lost_one_record_is_told_from_both_ends(root: u64, lost: Missing, linked: bool) -> (out: (Below<u64>, Above<u64>))
    ensures
        !(out.0 is Nothing), out.0 matches Below::On(told) ==> told == root,
        out.1 is Lost || out.1 == Above::On(root), out.1 is Lost ==> lost is Register,
{
    let register = matches!(lost, Missing::Register);
    let recorded = Recorded { over: false, born: !register, borrowed: if register { None } else { Some(root) } };
    let written = if matches!(lost, Missing::Reference) { None } else { Some(root) };
    let listed = !matches!(lost, Missing::ListEntry);
    let member = !matches!(lost, Missing::BirthRecord);
    (below(recorded, !register || linked, written, listed), above(recorded, member, true))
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
