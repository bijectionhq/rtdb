#![allow(unexpected_cfgs)]

//! Every witnessed decision has one version and one time. At a shared
//! floor only the version and the predecessor change between decisions.
//! A grant is speculative until the caller stages its record.

use rtdb_tx::{
    system_time::TimeReq,
    time_window::{TimeWindow, WindowFit},
    transact::GrantedTime,
};
use rtdb_value::{coord::Version, timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Grant {
    pub version: Version,
    pub time: GrantedTime,
    pub fit: WindowFit,
}

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

    pub(super) open spec fn start(previous: Option<Timestamp>, floor: Timestamp) -> int {
        match previous {
            Some(t) if floor.0 <= t.0 => t.0 + 1,
            _ => floor.0 as int,
        }
    }

    /// The open upper time endpoint is never issued. A refused member
    /// leaves the most recent successful assignment in place.
    pub(super) open spec fn predecessor(previous: Option<Timestamp>, floor: Timestamp, i: int)
        -> Option<Timestamp>
    {
        let first = start(previous, floor);
        if i == 0 || first >= i64::MAX { previous }
        else if first + i >= i64::MAX { Some(Timestamp((i64::MAX - 1) as i64)) }
        else { Some(Timestamp((first + i - 1) as i64)) }
    }

    pub(super) open spec fn judged(window: TimeWindow, time: int) -> WindowFit {
        if time >= i64::MAX { WindowFit::Inside }
        else if window.before matches Some(b) && b.0 <= time { WindowFit::Late }
        else if window.not_before matches Some(b) && time < b.0 { WindowFit::Early }
        else { WindowFit::Inside }
    }

    pub(super) open spec fn exact(grants: Seq<Grant>, first: Version,
        previous: Option<Timestamp>, floor: Timestamp) -> bool
    {
        forall |i: int| 0 <= i < grants.len() ==> {
            &&& (#[trigger] grants[i]).version.0 == first.0 + i
            &&& grants[i].time.predecessor == predecessor(previous, floor, i)
            &&& grants[i].time.request == TimeReq::Observed(floor.0)
            &&& grants[i].time.lead is None
            &&& grants[i].fit == WindowFit::Inside
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.version == version,
        out.0.time == (GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None }),
        out.0.fit == judged(window, start(previous, floor)),
        out.1 == if start(previous, floor) < i64::MAX {
            Some(Timestamp(start(previous, floor) as i64))
        } else { previous },
))]
fn issue(version: Version, previous: Option<Timestamp>, floor: Timestamp, window: TimeWindow)
    -> (Grant, Option<Timestamp>)
{
    let time = GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None };
    let (fit, following) = match time.assigned() {
        Ok(at) => (window.fit(at), Some(at)),
        Err(_) => (WindowFit::Inside, previous),
    };
    (Grant { version, time, fit }, following)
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

    /// Both inclusive endpoints must fit. In particular a signed stream
    /// may run out of log positions before it runs out of versions.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out == Err(Fault::Order)) == (count > 0 && first.0 <= self.taken().0),
            (out is Ok) == (count == 0 || (self.taken().0 < first.0
                && first.0 + count <= u64::MAX + 1 && next + count <= u64::MAX + 1)),
            out matches Ok(items) ==> items@.len() == count && exact(items@, first, previous, floor),
    ))]
    pub(super) fn batch(&self, next: u64, first: Version, previous: Option<Timestamp>, floor: Timestamp, count: usize)
        -> Result<Vec<Grant>, Fault>
    {
        if count == 0 { return Ok(Vec::new()); }
        self.check(first)?;
        let more = (count - 1) as u64;
        if first.0.checked_add(more).is_none() || next.checked_add(more).is_none() {
            return Err(Fault::Exhausted);
        }
        let mut grants = Vec::with_capacity(count);
        let mut prior = previous;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                grants@.len() <= count,
                first.0 + count <= u64::MAX + 1,
                exact(grants@, first, previous, floor),
                prior == predecessor(previous, floor, grants@.len() as int),
            decreases count - grants@.len(),
        ))]
        while grants.len() < count {
            let version = Version(first.0 + grants.len() as u64);
            let (grant, following) = issue(version, prior, floor, TimeWindow::OPEN);
            grants.push(grant);
            prior = following;
        }
        Ok(grants)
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
