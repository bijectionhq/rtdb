//! A held answer is deleted behind a fence that no later change opens again.

use crate::{
    contract::Law,
    fence_step::{Changed, WitnessChange, WitnessFence},
    hold_run::{self, filled, same, HoldRun},
    reserve_run::{self, announced, seen_last, ReserveRun, Wanted},
};
use vstd::prelude::*;

verus! {

/// A purge refuses every read that began before it.
fn a_purge_ends_every_reading_of_before(fence: WitnessFence, admitted: WitnessFence, minimum: u64)
    requires admitted.generation <= fence.generation,
{
    if let Changed::Write(next) = fence.changed(WitnessChange::Purge) {
        let admits = next.admits(admitted, minimum);
        assert(!admits);
    }
}

/// No answer below a raised floor is recorded any more.
fn a_raised_floor_admits_nothing_below_it(fence: WitnessFence, floor: u64, admitted: WitnessFence, minimum: u64)
    requires minimum < floor,
{
    let now = match fence.changed(WitnessChange::Raise(floor)) {
        Changed::Write(next) => next,
        Changed::Stands | Changed::Exhausted => fence,
    };
    let admits = now.admits(admitted, minimum);
    assert(!admits);
}

/// What the fence refused stays refused after any change, so a pass may delete an answer that it saw refused.
fn a_refused_answer_stays_refused(fence: WitnessFence, change: WitnessChange, admitted: WitnessFence, minimum: u64)
    requires admitted.generation <= fence.generation,
{
    let before = fence.admits(admitted, minimum);
    if let Changed::Write(next) = fence.changed(change) {
        let after = next.admits(admitted, minimum);
        assert(!before ==> !after);
    }
}

/// A reader gets the right to fill only by a look that came after its last marker and still showed its own generation.
proof fn a_right_to_fill_has_a_second_look<E>(wanted: Wanted, fence: WitnessFence, index: int)
    requires
        <ReserveRun as Law<reserve_run::Ask, reserve_run::Told<E>, reserve_run::End<E>>>::meets(wanted, Ok(fence)),
        0 <= index < wanted.total,
    ensures announced(index), seen_last(fence), fence.generation == wanted.admitted.generation, wanted.minimum >= fence.floor,
{
}

/// An answer counts as held only where its bytes stand.
proof fn a_held_answer_stands<T, E>()
    requires <HoldRun as Law<hold_run::Ask<T>, hold_run::Told<E>, hold_run::End<E>>>::meets((), Ok(())),
    ensures filled() || same(),
{
}

/// What lies under the name of one answer that an erase reaches. The name is made from the bytes, so no other answer has it.
pub enum Lying {
    Nothing,
    /// The marker of a reader of this generation. No two markers have one tag, also after a deletion.
    Marker { generation: nat, tag: nat },
    /// The answer, recorded by a reader of this generation.
    Answer { generation: nat },
}

pub struct World {
    /// The generation of the fence.
    pub generation: nat,
    pub lying: Lying,
    /// The tag of the next marker.
    pub next: nat,
    /// The generation that the last finished purge made.
    pub purged: nat,
    /// The markers whose readers may fill them: the generation of each reader, and the tag.
    pub rights: Set<(nat, nat)>,
}

pub enum Step {
    /// A purge makes another generation, before it lists anything.
    Fence,
    /// The purge that made `generation` deletes what it finds under the name, or finds nothing.
    Sweep { generation: nat },
    /// A marker of a reader of `generation` arrives, however late.
    Announce { generation: nat },
    /// A reader of a later generation takes the marker over.
    TakeOver { generation: nat },
    /// A reader that knows `tag` looks at the fence again, and sees its own generation.
    LookAgain { generation: nat, tag: nat },
    /// The fill of a reader arrives, however late.
    Fill { generation: nat, tag: nat },
}

/// `to` can follow `from` by `step`.
pub open spec fn follows(from: World, step: Step, to: World) -> bool {
    match step {
        Step::Fence => to == (World { generation: from.generation + 1, ..from }),
        Step::Sweep { generation } => from.purged <= generation <= from.generation
            && to == (World { lying: Lying::Nothing, purged: generation, ..from }),
        Step::Announce { generation } => generation <= from.generation && from.lying is Nothing
            && to == (World { lying: Lying::Marker { generation, tag: from.next }, next: from.next + 1, ..from }),
        Step::TakeOver { generation } => generation <= from.generation
            && (from.lying matches Lying::Marker { generation: old, .. } && old < generation)
            && to == (World { lying: Lying::Marker { generation, tag: from.next }, next: from.next + 1, ..from }),
        Step::LookAgain { generation, tag } => tag < from.next && from.generation == generation
            && to == (World { rights: from.rights.insert((generation, tag)), ..from }),
        Step::Fill { generation, tag } => from.rights.contains((generation, tag))
            && (from.lying matches Lying::Marker { tag: own, .. } && own == tag)
            && to == (World { lying: Lying::Answer { generation }, ..from }),
    }
}

/// No answer of a generation that a finished purge ended lies under the name, and nobody can put one there.
pub open spec fn clean(world: World) -> bool {
    &&& world.purged <= world.generation
    &&& (world.lying matches Lying::Answer { generation } ==> world.purged <= generation)
    &&& (world.lying matches Lying::Marker { tag, .. } ==> tag < world.next)
    &&& forall|right: (nat, nat)| #[trigger] world.rights.contains(right) ==> right.1 < world.next
        && (right.0 < world.purged ==> !(world.lying matches Lying::Marker { tag, .. } && tag == right.1))
}

/// Whatever arrives late, no answer that a purge ended is recorded after it. The reader's second look is what this rests on.
proof fn no_answer_is_recorded_after_its_purge(from: World, step: Step, to: World)
    requires clean(from), follows(from, step, to),
    ensures clean(to),
{
}

}
