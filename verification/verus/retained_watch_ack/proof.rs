#![feature(proc_macro_hygiene)]

extern crate self as rtdb_log;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/log/src/segment_log/record_frame.rs"]
mod record_frame;
#[path = "../../../rust/crates/log/src/segment_log/charge.rs"]
mod charge;

mod segment_log {
    pub use crate::charge::retained_charge;
}

#[path = "../../../rust/crates/writer/src/acknowledged.rs"]
mod acknowledged;
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/queue.rs"]
mod queue;

use acknowledged::{Cut, Frame, admits_entry, belongs_to, bind, projects};
use vstd::prelude::*;

verus! {

/// The queue and keeper checks do not share a representation. Any sealing
/// transformation can intervene. Confirmation succeeds exactly when the cut,
/// reply, count and every projected position agree with the drained prefix.
fn drain_and_confirm<Q, W, B, Stamp, Cost, Project>(
    staged: &mut std::collections::VecDeque<queue::Staged<Q, W>>, capacity: usize, limit: u64,
    stamp: Stamp, cost: Cost, items: Ghost<Seq<queue::Item>>,
    cut: Cut, observed: u64, frames: Vec<Frame<B>>, tail: [u8; 32],
    project: Project, stamps: Ghost<Seq<(u64, u64)>>, owner: u128,
)
    where
        Stamp: Fn(&W) -> (u64, u64),
        Cost: Fn(&queue::Staged<Q, W>) -> u64,
        Project: Fn(&B) -> (u64, u64),
    requires
        queue::measured(old(staged)@, stamp, cost, items@),
        projects(frames@, project, stamps@),
{
    if staged.len() == 0 { return; }
    let (_, epoch) = stamp(&staged[0].write);
    assert(epoch == items@[0].1);
    let Some((waiters, writes, end)) = queue::drain(staged, capacity, limit, stamp, cost, items) else {
        assert(staged@ == old(staged)@);
        assert(capacity == 0 || items@[0].0 == 0);
        return;
    };
    let ghost n = writes@.len();
    assert(queue::fits(items@, capacity, limit, n as int));
    assert forall|k: int| #[trigger] queue::fits(items@, capacity, limit, k) implies k <= n by {}
    let ghost agrees = cut.epoch == items@[0].1 && cut.through == end && observed == end
        && stamps@.len() == n && forall|i: int| 0 <= i < n ==>
            (#[trigger] stamps@[i]) == (items@[i].0, items@[i].1);
    let accepted = bind(cut, observed, frames, tail, project, stamps);
    let Some(batch) = accepted else {
        assert(!agrees);
        return;
    };
    let confirmed = batch.confirms(epoch, end, waiters.len());
    assert(confirmed == agrees);
    if confirmed {
        let (first, last) = batch.interval();
        assert(first == items@[0].0 && last == end);
        let (actual, records, digest) = batch.into_parts();
        let current = belongs_to(&actual, owner, epoch);
        assert(current == (owner == cut.log_number));
        assert(actual.through == observed && digest@ == tail@);
        assert(records@.len() == waiters@.len());
        assert(staged@ == old(staged)@.skip(n as int));
        assert forall|i: int| 0 <= i < n implies {
            &&& (#[trigger] records@[i]) == frames@[i]
            &&& stamps@[i].0 == first + i
            &&& waiters@[i] == old(staged)@[i].work
            &&& writes@[i] == old(staged)@[i].write
        } by {}
    }
}

/// Instantiate the queue projections on arbitrary controls, arbitrary byte
/// estimates and arbitrary waiter identities without a precondition.
fn take_prefix<Q>(
    staged: &mut std::collections::VecDeque<queue::Staged<Q, queue::Item>>, capacity: usize, limit: u64,
) {
    let stamp = |write: &queue::Item| -> (r: (u64, u64))
        ensures r == (write.0, write.1),
    { (write.0, write.1) };
    let cost = |item: &queue::Staged<Q, queue::Item>| -> (r: u64)
        ensures r == item.write.2,
    { item.write.2 };
    let ghost items = Seq::new(staged@.len(), |i: int| staged@[i].write);
    let result = queue::drain(staged, capacity, limit, stamp, cost, Ghost(items));
    if let Some((waiters, writes, through)) = result {
        let ghost n = writes@.len();
        assert(0 < n <= capacity && n <= items.len());
        assert(n == 1 || queue::bytes(items, n as int) <= limit);
        assert(through == items[0].0 + n - 1);
        assert(staged@ == old(staged)@.skip(n as int));
        assert forall|i: int| 0 <= i < n implies {
            &&& (#[trigger] writes@[i]).0 == items[0].0 + i
            &&& writes@[i].1 == items[0].1
            &&& waiters@[i] == old(staged)@[i].work
        } by { assert(items[i] == old(staged)@[i].write); }
    } else {
        assert(staged@ == old(staged)@);
    }
}

/// No assumptions on the count, endpoint, reply, epoch or ordering. The caller
/// supplies exactly the position and epoch it reads from each prepared write.
fn publication<W, Project: Fn(&W) -> (u64, u64)>(
    cut: Cut, observed: u64, frames: Vec<Frame<W>>, tail: [u8; 32], project: Project,
    stamps: Ghost<Seq<(u64, u64)>>, owner: u128, epoch: u64, through: u64, count: usize,
)
    requires projects(frames@, project, stamps@),
{
    let accepted = bind(cut, observed, frames, tail, project, stamps);
    let ghost eligible = observed == cut.through && 0 < frames@.len() <= observed
        && forall|i: int| 0 <= i < frames@.len() ==> {
            &&& #[trigger] stamps@[i].0 + frames@.len() == observed + i + 1
            &&& stamps@[i].1 == cut.epoch
        };
    assert(accepted.is_some() == eligible);
    if let Some(batch) = accepted {
        let confirmed = batch.confirms(epoch, through, count);
        let before = batch.before();
        let (first, end) = batch.interval();
        let held = batch.frames();
        assert(held@ == frames@);
        let (actual, published, last) = batch.into_parts();
        let belongs = belongs_to(&actual, owner, epoch);
        assert(confirmed == (through == observed && count == frames@.len() && epoch == cut.epoch));
        assert(belongs == (owner == cut.log_number && epoch == cut.epoch));
        assert(before < observed && before + published@.len() == observed);
        assert(first == before + 1 && end == observed);
        assert(confirmed ==> first + count == through + 1);
        assert(last@ == tail@);
        assert forall|i: int| 0 <= i < published@.len() implies {
            &&& before < stamps@[i].0 <= observed
            &&& stamps@[i].0 == first + i
            &&& stamps@[i].0 == before + 1 + i
            &&& stamps@[i].1 == actual.epoch
            &&& #[trigger] published@[i].write == frames@[i].write
            &&& published@[i].charge == frames@[i].charge
            &&& published@[i].digest == frames@[i].digest
        } by {}
    }
}

/// Instantiate the projection by reading the two coordinates. This has no
/// precondition on the vector, including interleaved or repeated coordinates.
fn positioned(cut: Cut, observed: u64, frames: Vec<Frame<(u64, u64)>>, tail: [u8; 32]) {
    let read = |write: &(u64, u64)| -> (answer: (u64, u64))
        ensures answer == *write,
    {
        *write
    };
    let ghost stamps = Seq::new(frames@.len(), |i: int| frames@[i].write);
    assert forall|i: int| 0 <= i < frames@.len() implies stamps[i] == (#[trigger] frames@[i]).write by {}
    let accepted = bind(cut, observed, frames, tail, read, Ghost(stamps));
    assert(accepted.is_some() == (observed == cut.through && 0 < frames@.len() <= observed
        && forall|i: int| 0 <= i < frames@.len() ==> {
            &&& (#[trigger] frames@[i]).write.0 + frames@.len() == observed + i + 1
            &&& frames@[i].write.1 == cut.epoch
        }));
}

fn one_record<W>(write: W, stored: &[u8], identity: [u8; 32]) {
    let frame = Frame::new(write, stored, identity);
    assert(frame.write == write && frame.digest == identity);
    assert(frame.charge > 0);
    assert(frame.charge == if stored.len() == 0 { 1 } else { stored.len() as u64 });
}

fn input_entries_use_one_writer_epoch_and_contiguous_positions() {
    let next = admits_entry(10, 1, 11, 5, 5);
    let zero = admits_entry(0, 0, 0, 5, 5);
    let gap = admits_entry(10, 1, 12, 5, 5);
    let foreign = admits_entry(10, 1, 11, 5, 4);
    let exhausted = admits_entry(u64::MAX, 1, 0, 5, 5);
    assert(next && !zero && !gap && !foreign && !exhausted);
}

}
