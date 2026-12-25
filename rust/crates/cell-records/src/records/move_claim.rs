//! What an order to move a database hears from the route, and who carries on a move that the route holds.
//!
//! An order names the pool and the generation of the route that it leaves. Every end of a move uses up its generation: a
//! publication gives the destination the next one, and so do a cancellation and an abort to the source. [`claim`] calls an
//! order lost only where its generation is used up or another move is using it up. Such an order can never be selected
//! (`RTDB.System.Multi.MoveClaim`), so its refusal may be recorded. Before that the order hears to ask again: the earlier
//! move of the database can be published and not released yet, and then the route already names the next generation.
//!
//! [`left_move`] says what the recovery does with a balance move that the route holds. The Verus area `move_claim` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the route stands, seen by an order that leaves one pool. `here` says that the generation is of that pool.
#[derive(Clone, Copy)]
// lean-link: move_claim
pub enum Place {
    /// The route ended with its database.
    Absent,
    /// A birth holds the place. No generation was published yet.
    Unborn,
    At { generation: u64, here: bool },
    /// A move from `generation` holds the route, until its source is marked. `own` says that it is this order's.
    Leaving { generation: u64, here: bool, own: bool },
    /// A declared loss gave the place to a successor.
    Replaced,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: move_claim
pub enum Claim {
    /// The order may reserve the route.
    Take,
    /// The route holds the move of this order.
    GoOn,
    /// The order can never be selected.
    Lost,
    /// Nothing is decided. Ask again.
    Wait,
}

/// What the recovery does with a balance move that two of its scans in a row found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LeftMove {
    /// The work of the pool class names the move, and its holder carries it on.
    Leave,
    /// Moves the database, or gives it back to its source if that refuses the move.
    CarryOn,
    /// The destination serves. Only the source's mark and the release are left.
    Finish,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the generation that an order names is used up, or is being used up by another move.
// lean-link: move_claim = RTDB.System.Multi.MoveClaim.usedUp
pub open spec fn used_up(place: Place, named: u64) -> bool {
    match place {
        Place::Absent => true,
        Place::Replaced => true,
        Place::Unborn => false,
        Place::At { generation, here } => named < generation || (generation == named && !here),
        Place::Leaving { generation, here, own } => named < generation || (generation == named && !(here && own)),
    }
}

/// What an order hears. `opens` says that it may still reserve the route.
// lean-link: move_claim = RTDB.System.Multi.MoveClaim.claim
pub open spec fn claimed(place: Place, named: u64, opens: bool) -> Claim {
    match place {
        Place::Absent => Claim::Lost,
        Place::Replaced => Claim::Lost,
        Place::Unborn => Claim::Wait,
        Place::At { generation, here } =>
            if generation < named { Claim::Wait }
            else if named < generation || !here { Claim::Lost }
            else if opens { Claim::Take }
            else { Claim::Wait },
        Place::Leaving { generation, here, own } =>
            if generation < named { Claim::Wait }
            else if named < generation || !here || !own { Claim::Lost }
            else { Claim::GoOn },
    }
}

} // verus!

/// What an order that names the generation `named` hears. `opens` is false for an order whose receipt expired: it carries a
/// move on and never begins one.
#[cfg_attr(verus_keep_ghost, verus_spec(told =>
    ensures
        told == claimed(place, named, opens),
        told is Lost <==> used_up(place, named),
        told is Take ==> opens && place == (Place::At { generation: named, here: true }),
        told is GoOn ==> place == (Place::Leaving { generation: named, here: true, own: true }),
))]
pub fn claim(place: Place, named: u64, opens: bool) -> Claim {
    match place {
        Place::Absent | Place::Replaced => Claim::Lost,
        Place::Unborn => Claim::Wait,
        Place::At { generation, here } => {
            if generation < named { return Claim::Wait; }
            if generation > named || !here { return Claim::Lost; }
            if opens { Claim::Take } else { Claim::Wait }
        }
        Place::Leaving { generation, here, own } => {
            if generation < named { return Claim::Wait; }
            if generation > named || !here || !own { return Claim::Lost; }
            Claim::GoOn
        }
    }
}

/// `named` says that the work of the pool class names the move, read after the route: the work is written before its move
/// is reserved, and a work that was dropped never names the move again. So a move without work is left for good.
#[cfg_attr(verus_keep_ghost, verus_spec(told =>
    ensures
        told is Leave <==> named,
        told is Finish <==> !named && published,
))]
pub fn left_move(named: bool, published: bool) -> LeftMove {
    if named { return LeftMove::Leave; }
    if published { LeftMove::Finish } else { LeftMove::CarryOn }
}
