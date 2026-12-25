//! One source of a lost region is opened for at most one replacement that can be born.
//!
//! The replacements are numbers. That a fence in a head slot lasts, and that it is set only where nothing was born, is
//! Logkeeper's create-only slot. That the image is opened only for the named replacement is `admit_restore`, by reading.

use crate::exposure_slot::*;
use vstd::prelude::*;

verus! {

pub ghost struct World {
    /// The replacement that the witness names.
    pub named: Option<int>,
    pub given_up: Set<int>,
    /// The replacements whose head slot is fenced. Nothing was born under them, and nothing will be.
    pub fenced: Set<int>,
    /// The replacements that had a database born from the image.
    pub born: Set<int>,
}

/// How the slot of the world looks to `replacement`.
pub open spec fn names(world: World, replacement: int) -> Option<bool> {
    match world.named {
        None => None,
        Some(named) => Some(named == replacement),
    }
}

/// Whoever was born from the image is still named, and nobody was born under a fenced id.
pub open spec fn sound(world: World) -> bool {
    &&& forall|n: int| #[trigger] world.born.contains(n) ==> world.named == Some(n) && !world.fenced.contains(n)
}

pub open spec fn start() -> World {
    World { named: None, given_up: Set::empty(), fenced: Set::empty(), born: Set::empty() }
}

proof fn nothing_is_born_at_first()
    ensures sound(start()),
{
}

/// **A replacement is named only while no other one can be born.** A name that stands changes nothing.
fn a_name_is_taken_only_from_nobody(Ghost(world): Ghost<World>, Ghost(n): Ghost<int>, named: Option<bool>, given_up: bool) -> (out: Naming)
    requires
        sound(world),
        named == names(world, n),
        given_up == world.given_up.contains(n),
    ensures
        out is Take ==> sound(World { named: Some(n), ..world }) && world.born =~= Set::<int>::empty(),
        out is Stands ==> world.named == Some(n),
        given_up ==> out is Refuse,
{
    let out = naming(named, given_up);
    proof {
        if out is Take { assert(forall|m: int| !world.born.contains(m)); }
    }
    out
}

/// A birth from the image: only the named replacement has it open, and its head slot is free.
proof fn a_birth_is_of_the_named_one(world: World, n: int)
    requires
        sound(world),
        world.named == Some(n),
        !world.fenced.contains(n),
    ensures sound(World { born: world.born.insert(n), ..world }),
{
}

/// A fence is set only where nothing was born.
proof fn a_fence_ends_no_database(world: World, n: int)
    requires
        sound(world),
        !world.born.contains(n),
    ensures sound(World { fenced: world.fenced.insert(n), ..world }),
{
}

/// **Only a replacement that was never born gives its name up**, so the source becomes free for another one only then.
fn a_name_is_given_up_only_unborn(Ghost(world): Ghost<World>, Ghost(n): Ghost<int>, named: Option<bool>, fenced: bool) -> (out: bool)
    requires
        sound(world),
        named == names(world, n),
        fenced ==> world.fenced.contains(n),
    ensures
        out ==> sound(World { named: None, given_up: world.given_up.insert(n), ..world }) && !world.born.contains(n),
{
    let out = gives_up(named, fenced);
    proof {
        if out { assert(forall|m: int| !world.born.contains(m)); }
    }
    out
}

/// **A late attempt of a replacement that was given up is refused**, whoever is named by then.
fn a_late_attempt_is_refused(named: Option<bool>) -> (out: Naming)
    ensures out is Refuse,
{
    naming(named, true)
}

/// **Two replacements are never both born from one source.**
proof fn one_source_has_one_database(world: World, one: int, two: int)
    requires
        sound(world),
        world.born.contains(one),
        world.born.contains(two),
    ensures one == two,
{
}

}
