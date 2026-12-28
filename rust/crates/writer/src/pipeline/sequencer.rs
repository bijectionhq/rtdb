#![allow(unexpected_cfgs)]

//! Every witnessed decision has one version and one time. At a shared
//! floor only the version and the predecessor change between decisions.
//! A grant is speculative until the caller stages its record.

use rtdb_tx::{
    system_time::{TimeReq, earliest, predecessor},
    time_window::{TimeWindow, WindowFit},
    transact::GrantedTime,
};
use rtdb_storage_encoding::{coord::Version, position::TransactionKey};
use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Grant {
    pub version: Version,
    pub time: GrantedTime,
    pub fit: WindowFit,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault {
    Order,
    Exhausted,
}

pub(super) struct Sequencer {
    last: Version,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Sequencer {
        pub(super) closed spec fn taken(&self) -> Version { self.last }
    }

    /// The least time after `previous` that is no earlier than `floor` (Lean `Core.History.Time.stepPast`).
    // lean-link: sequencer = RTDB.Core.History.Time.stepPast
    pub(super) open spec fn first_time(previous: Option<i64>, floor: i64) -> int {
        match previous {
            Some(last) => if floor <= last { last + 1 } else { floor as int },
            None => floor as int,
        }
    }

    /// Every decision of a parallel batch gets a version above `last` that fits a signed id, and a time below the open end
    /// of the clock (Lean `Writer.Sequencer.launches`).
    // lean-link: sequencer = RTDB.Writer.Sequencer.launches
    pub(super) open spec fn launches(last: u64, first: u64, previous: Option<i64>, floor: i64, count: usize) -> bool {
        count == 0 || (last < first && first + count <= i64::MAX + 1
            && first_time(previous, floor) + count <= i64::MAX)
    }

    pub(super) open spec fn micros(time: Option<Timestamp>) -> Option<i64> {
        match time { Some(t) => Some(t.0), None => None }
    }

    pub(super) open spec fn start(previous: Option<Timestamp>, floor: Timestamp) -> int {
        first_time(micros(previous), floor.0)
    }

    pub(super) open spec fn judged(window: TimeWindow, time: int) -> WindowFit {
        if time >= i64::MAX { WindowFit::Inside }
        else if window.before matches Some(b) && b.0 <= time { WindowFit::Late }
        else if window.not_before matches Some(b) && time < b.0 { WindowFit::Early }
        else { WindowFit::Inside }
    }
}

/// A replayable cursor over an entire prevalidated parallel batch.
/// The least assignable tick encodes the previous time in one word.
/// Only an empty batch can carry an exhausted clock into next().
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Batch {
    first: Version,
    bound: i64,
    floor: Timestamp,
    count: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Batch {
        pub(super) closed spec fn state(self) -> (Version, Option<Timestamp>, Timestamp, usize) {
            let previous = if self.bound == i64::MIN { None }
                else { Some(Timestamp((self.bound - 1) as i64)) };
            (self.first, previous, self.floor, self.count)
        }

        #[verifier::type_invariant]
        closed spec fn fits(&self) -> bool {
            self.count == 0 || (self.first.0 + self.count <= i64::MAX + 1
                && start(self.state().1, self.floor) + self.count <= i64::MAX)
        }

        pub(super) open spec fn member(&self, i: int) -> (Grant, TransactionKey) {
            let (first, previous, floor, _) = self.state();
            let at = start(previous, floor) + i;
            let prior = if i == 0 { previous } else { Some(Timestamp((at - 1) as i64)) };
            let v = first.0 + i;
            (
                Grant {
                    version: Version(v as u64),
                    time: GrantedTime { predecessor: prior, request: TimeReq::Observed(floor.0), lead: None },
                    fit: WindowFit::Inside,
                },
                TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(v as i64), system_time: Timestamp(at as i64) },
            )
        }

        pub(super) open spec fn items(&self) -> Seq<(Grant, TransactionKey)> {
            Seq::new(self.state().3 as nat, |i: int| self.member(i))
        }

        closed spec fn flags(&self) -> Seq<bool> {
            Seq::new(self.state().3 as nat, |_: int| true)
        }
    }

    impl vstd::std_specs::iter::IteratorSpecImpl for Batch {
        open spec fn obeys_prophetic_iter_laws(&self) -> bool { true }

        closed spec fn remaining(&self) -> Seq<Self::Item> { self.items() }

        closed spec fn produces(&self) -> Seq<bool> { self.flags() }

        closed spec fn decrease(&self) -> Option<nat> { Some(self.state().3 as nat) }

        closed spec fn peek(&self, i: int) -> Option<Self::Item> {
            if 0 <= i < self.state().3 { Some(self.member(i)) } else { None }
        }
    }
}

impl Iterator for Batch {
    type Item = (Grant, TransactionKey);

    fn next(&mut self) -> Option<Self::Item> {
        self.take_grant()
    }
}

impl Batch {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> old(self).state().3 == 0,
            out is None ==> *final(self) == *old(self),
            out is Some ==> out->0 == old(self).member(0),
            out is Some ==> final(self).state().3 + 1 == old(self).state().3,
            out is Some ==> final(self).items() =~= old(self).items().drop_first(),
            out is Some ==> final(self).flags() =~= old(self).flags().drop_first(),
    ))]
    fn take_grant(&mut self) -> Option<(Grant, TransactionKey)> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        if self.count == 0 { return None; }
        let previous = match predecessor(self.bound) {
            Some(t) => Some(Timestamp(t)),
            None => None,
        };
        let (grant, at) = issue(self.first, previous, self.floor, TimeWindow::OPEN);
        let key = rtdb_storage_encoding::position::TransactionKey::from_version(self.first, at?)?;
        *self = Self {
            first: Version(self.first.0 + 1),
            bound: key.system_time.0 + 1,
            floor: self.floor,
            count: self.count - 1,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.items() =~= old(self).items().drop_first());
            assert(self.flags() =~= old(self).flags().drop_first());
        }
        Some((grant, key))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.version == version,
        out.0.time == (GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None }),
        out.0.fit == judged(window, start(previous, floor)),
        out.1 == if start(previous, floor) < i64::MAX {
            Some(Timestamp(start(previous, floor) as i64))
        } else { None },
))]
fn issue(version: Version, previous: Option<Timestamp>, floor: Timestamp, window: TimeWindow)
    -> (Grant, Option<Timestamp>)
{
    let time = GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None };
    let (fit, assigned) = match time.assigned() {
        Ok(at) => (window.fit(at), Some(at)),
        Err(_) => (WindowFit::Inside, None),
    };
    (Grant { version, time, fit }, assigned)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.taken() == last))]
pub(super) fn home(last: Version) -> Sequencer {
    Sequencer { last }
}

impl Sequencer {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.taken()))]
    pub(super) fn last(&self) -> Version { self.last }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == (self.taken().0 < first.0),
            out is Err ==> out == Err(Fault::Order),
    ))]
    fn check(&self, first: Version) -> Result<(), Fault> {
        if first.0 <= self.last().0 { Err(Fault::Order) } else { Ok(()) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out == Err(Fault::Order)) == (first.0 <= self.taken().0),
            (out is Ok) == (self.taken().0 < first.0),
            out matches Ok(grant) ==> {
                &&& grant.version == first
                &&& grant.time == (GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None })
                &&& grant.fit == judged(window, start(previous, floor))
            },
    ))]
    pub(super) fn grant(&self, first: Version, previous: Option<Timestamp>, floor: Timestamp, window: TimeWindow)
        -> Result<Grant, Fault>
    {
        self.check(first)?;
        Ok(issue(first, previous, floor, window).0)
    }

    /// Validate the complete parallel batch before consuming a single
    /// resolved input. Versions and log positions have inclusive maxima,
    /// while the maximum timestamp is the open endpoint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out == Err(Fault::Order)) == (count > 0 && first.0 <= self.taken().0),
            (out is Ok) == (launches(self.taken().0, first.0, micros(previous), floor.0, count)
                && (count == 0 || next + count <= u64::MAX + 1)),
            out matches Ok(batch) ==> {
                &&& batch.state() == (first,
                    if previous == Some(Timestamp(i64::MAX)) { Some(Timestamp((i64::MAX - 1) as i64)) }
                    else { previous },
                    floor, count)
                &&& batch.remaining() == batch.items()
            },
    ))]
    pub(super) fn batch(&self, next: u64, first: Version, previous: Option<Timestamp>, floor: Timestamp, count: usize)
        -> Result<Batch, Fault>
    {
        let bound = earliest(match previous { Some(t) => Some(t.0), None => None });
        if count > 0 {
            self.check(first)?;
            let more = (count - 1) as u64;
            let Some(end) = first.0.checked_add(more) else { return Err(Fault::Exhausted); };
            if next.checked_add(more).is_none() || rtdb_storage_encoding::position::TxId::from_version(Version(end)).is_none() {
                return Err(Fault::Exhausted);
            }
            let at = floor.0.max(bound);
            if at as i128 + more as i128 >= i64::MAX as i128 { return Err(Fault::Exhausted); }
        }
        Ok(Batch { first, bound, floor, count })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).taken().0 == if last.0 > old(self).taken().0 { last.0 } else { old(self).taken().0 },
    ))]
    pub(super) fn took(&mut self, last: Version) {
        self.last.0 = self.last.0.max(last.0);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).taken() == last))]
    pub(super) fn resume(&mut self, last: Version) {
        self.last = last;
    }
}

#[cfg(test)]
mod tests;
