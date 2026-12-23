//! What the packing of settled blocks makes of a series.

use crate::settled_run::{Load, Place};
use vstd::prelude::*;

verus! {

/// One packed block: how many blocks it holds, and their load.
struct Packed { blocks: usize, load: Load }

/// SETTLED-RUN-1: each packed block is within the limits, or it is one block that is larger by itself.
fn a_packed_block_is_within_the_limits_or_one_block(blocks: &Vec<Load>) -> (packed: Vec<Packed>)
    ensures
        forall|r: int| 0 <= r < packed@.len() ==> (#[trigger] packed@[r]).load.packed() || packed@[r].blocks == 1,
{
    let mut packed: Vec<Packed> = Vec::new();
    let mut run = Packed { blocks: 0, load: Load::none() };
    let mut next = 0;
    while next < blocks.len()
        invariant
            next <= blocks@.len(),
            run.blocks <= next,
            run.load.packed(),
            forall|r: int| 0 <= r < packed@.len() ==> (#[trigger] packed@[r]).load.packed() || packed@[r].blocks == 1,
        decreases blocks@.len() - next,
    {
        let load = Load { rows: blocks[next].rows, bytes: blocks[next].bytes };
        next += 1;
        match run.load.place(load) {
            Place::Joins => { run = Packed { blocks: run.blocks + 1, load: run.load.with(load) }; }
            Place::Opens => {
                packed.push(run);
                run = Packed { blocks: 1, load };
            }
            Place::Alone => {
                packed.push(run);
                packed.push(Packed { blocks: 1, load });
                run = Packed { blocks: 0, load: Load::none() };
            }
        }
    }
    packed.push(run);
    packed
}

/// SETTLED-RUN-2: a run ends only before a block that its packed block could not hold.
fn a_run_ends_only_at_a_limit(run: Load, block: Load) -> (place: Place)
    ensures !(place is Joins) ==> !block.packed() || !run.packed_with(block),
{
    run.place(block)
}

}
