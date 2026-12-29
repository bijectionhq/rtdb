//! What the packing of settled blocks makes of a series.

use std::collections::BTreeMap;

use crate::settled_run::{Load, Place, Run, kept, written};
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

/// The versions of the sample at `start` that `blocks` wrote, in the order of the blocks.
#[verifier::opaque]
spec fn written_by<T>(blocks: Seq<(Load, Vec<(i64, T)>)>, start: i64) -> Seq<T>
    decreases blocks.len(),
{
    if blocks.len() == 0 {
        Seq::empty()
    } else {
        written_by(blocks.drop_last(), start) + written(blocks.last().1@, start)
    }
}

/// The versions of the sample at `start` that the packed blocks hold, in their order.
#[verifier::opaque]
spec fn packed_by<T>(packed: Seq<BTreeMap<i64, T>>, start: i64) -> Seq<T>
    decreases packed.len(),
{
    if packed.len() == 0 { Seq::empty() } else { packed_by(packed.drop_last(), start) + kept(packed.last()@, start) }
}

fn end_run<T>(packed: &mut Vec<BTreeMap<i64, T>>, run: &mut Run<T>)
    ensures
        final(run).wf(),
        forall|start: i64| #[trigger] packed_by(final(packed)@, start) + kept(final(run).view(), start)
            == packed_by(old(packed)@, start) + kept(old(run).view(), start),
        forall|start: i64| #[trigger] kept(final(run).view(), start) == Seq::<T>::empty(),
{
    packed.push(run.take());
    proof {
        reveal(packed_by);
        assert(packed@.drop_last() =~= old(packed)@);
        assert forall|start: i64| #[trigger] kept(run.view(), start) == Seq::<T>::empty() by {
            assert(kept(run.view(), start) =~= Seq::<T>::empty());
        }
        assert forall|start: i64| #[trigger] packed_by(packed@, start) + kept(run.view(), start)
            == packed_by(old(packed)@, start) + kept(old(run).view(), start) by {
            assert(packed_by(packed@, start) + kept(run.view(), start) =~= packed_by(packed@, start));
        }
    }
}

/// SETTLED-RUN-3: the packed blocks hold for each start all the versions that the blocks wrote, each once and in the order of
/// the blocks.
fn no_version_of_a_sample_is_lost_or_doubled<T>(blocks: Vec<(Load, Vec<(i64, T)>)>) -> (out: Option<Vec<BTreeMap<i64, T>>>)
    ensures
        out matches Some(packed) ==> forall|start: i64| #[trigger] packed_by(packed@, start) == written_by(blocks@, start),
{
    let ghost all = blocks@;
    let ghost mut done = Seq::<(Load, Vec<(i64, T)>)>::empty();
    let mut left = blocks;
    let mut packed: Vec<BTreeMap<i64, T>> = Vec::new();
    let mut run = Run::new();
    proof {
        reveal(packed_by);
        reveal(written_by);
        assert(done + left@ =~= all);
        assert forall|start: i64| #[trigger] packed_by(packed@, start) + kept(run.view(), start) == written_by(done, start) by {
            assert(packed_by(packed@, start) + kept(run.view(), start) =~= Seq::<T>::empty());
        }
    }
    while left.len() > 0
        invariant
            run.wf(),
            done + left@ == all,
            forall|start: i64| #[trigger] packed_by(packed@, start) + kept(run.view(), start) == written_by(done, start),
        decreases left@.len(),
    {
        let ghost before = left@;
        let (load, block) = left.remove(0);
        let ghost next = done.push((load, block));
        if !matches!(run.load().place(load), Place::Joins) { end_run(&mut packed, &mut run); }
        let ghost mut held = run.view();
        let ghost taken = block@;
        match run.join(load, block) {
            Ok(()) => {}
            Err(block) => {
                end_run(&mut packed, &mut run);
                proof { held = run.view(); }
                if run.join(load, block).is_err() { return None; }
            }
        }
        proof {
            reveal(written_by);
            assert(before[0] == (load, block));
            assert(next.drop_last() =~= done);
            assert(next + left@ =~= done + before);
            assert forall|start: i64| #[trigger] packed_by(packed@, start) + kept(run.view(), start) == written_by(next, start) by {
                assert(packed_by(packed@, start) + kept(held, start) == written_by(done, start));
                assert(packed_by(packed@, start) + (kept(held, start) + written(taken, start))
                    =~= (packed_by(packed@, start) + kept(held, start)) + written(taken, start));
            }
            done = next;
        }
    }
    end_run(&mut packed, &mut run);
    proof {
        assert(done =~= all);
        assert forall|start: i64| #[trigger] packed_by(packed@, start) == written_by(all, start) by {
            assert(packed_by(packed@, start) + kept(run.view(), start) =~= packed_by(packed@, start));
        }
    }
    Some(packed)
}

}
