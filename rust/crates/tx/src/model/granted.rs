#![allow(unexpected_cfgs)]

use rtdb_value::{coord::{TimedCut, Version}, timestamp::Timestamp};

use crate::system_time::{TimeRefusal, TimeReq, assign};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The inputs the sequencer used to assign a decision time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GrantedTime {
    pub predecessor: Option<Timestamp>,
    pub request: TimeReq,
    pub lead: Option<u64>,
}

impl GrantedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.result(),
    ))]
    pub fn assigned(self) -> Result<Timestamp, TimeRefusal> {
        let previous = match self.predecessor {
            Some(t) => Some(t.0),
            None => None,
        };
        Ok(Timestamp(assign(self.lead, previous, self.request)?))
    }
}

/// The time that a grant assigns at the head it was judged against. Only [`GrantedTime::at_head`] makes one, so no
/// decision can take the time of a grant that its head has passed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct AssignedTime {
    grant: GrantedTime,
    time: Timestamp,
}

/// Why a grant gives a decision no time.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ungranted {
    /// The head already holds a decision later than the grant's predecessor.
    Uncovered,
    Refused(TimeRefusal),
}

/// The coordinates that change together when rebinding a prepared submit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct FrameOrder {
    pub(crate) predecessor_position: Version,
    pub(crate) predecessor_time: Option<Timestamp>,
    pub(crate) position: Version,
    pub(crate) time: Timestamp,
    pub(crate) observed: Timestamp,
    pub(crate) assignment: Option<GrantedTime>,
}

/// SubmitFrame fields 2–6 and the four optional clock inputs. Absence of
/// a grant is distinct from an observed grant without a predecessor.
#[derive(Clone, Copy)]
pub(crate) struct OrderFields {
    pub(crate) predecessor_position: Option<u64>,
    pub(crate) predecessor_time: Option<i64>,
    pub(crate) position: Option<u64>,
    pub(crate) time: Option<i64>,
    pub(crate) observed: Option<i64>,
    pub(crate) effective_observed: Option<i64>,
    pub(crate) system_time_hint: Option<i64>,
    pub(crate) system_time_lead: Option<u64>,
    pub(crate) ordering_predecessor_time: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn raw(t: Option<Timestamp>) -> Option<i64> {
        match t { Some(at) => Some(at.0), None => None }
    }

    /// The predecessor of a grant is no earlier than the time of the head it is judged at (Lean `History.Time.covers`).
    // lean-link: batch_clock = RTDB.Core.History.Time.covers
    pub(crate) open spec fn covers_time(granted: Option<i64>, prior: Option<i64>) -> bool {
        match prior {
            None => true,
            Some(last) => match granted {
                Some(above) => last <= above,
                None => false,
            },
        }
    }

    impl GrantedTime {
        pub open spec fn result(self) -> Result<Timestamp, TimeRefusal> {
            match crate::system_time::spec_assign(self.lead, raw(self.predecessor), self.request) {
                Ok(t) => Ok(Timestamp(t)),
                Err(fault) => Err(fault),
            }
        }

        pub(crate) open spec fn covers(self, prior: Option<Timestamp>) -> bool {
            covers_time(raw(self.predecessor), raw(prior))
        }
    }

    /// The grant that a decision at `head` takes. A decision without one samples the clock at the head's own time.
    pub(crate) open spec fn granted_at(head: TimedCut, now: Timestamp, supplied: Option<GrantedTime>) -> Option<GrantedTime> {
        let prior = if head.basis.version.0 == 0 { None } else { Some(head.system_time) };
        match supplied {
            Some(g) => if g.covers(prior) { Some(g) } else { None },
            None => Some(GrantedTime { predecessor: prior, request: TimeReq::Observed(now.0), lead: None }),
        }
    }

    impl AssignedTime {
        pub(crate) closed spec fn from(self) -> GrantedTime { self.grant }
        pub(crate) closed spec fn at(self) -> Timestamp { self.time }

        #[verifier::type_invariant]
        closed spec fn assigned_by_its_grant(self) -> bool {
            self.grant.result() == Ok::<Timestamp, TimeRefusal>(self.time)
        }
    }

    impl FrameOrder {
        pub(crate) open spec fn valid(self, timed_refusal: bool) -> bool {
            &&& self.predecessor_position.0 + 1 == self.position.0
            &&& self.time.0 < i64::MAX
            &&& self.predecessor_time matches Some(t) ==> t.0 <= self.time.0
            &&& match self.assignment {
                Some(g) => g.covers(self.predecessor_time) && g.result() == Ok(self.time),
                None => !timed_refusal || crate::system_time::spec_assign(
                    None, raw(self.predecessor_time), TimeReq::Observed(self.observed.0)) == Ok(self.time.0),
            }
        }

        pub(crate) open spec fn wire(self) -> OrderFields {
            let g = self.assignment;
            OrderFields {
                predecessor_position: Some(self.predecessor_position.0),
                predecessor_time: raw(self.predecessor_time),
                position: Some(self.position.0),
                time: Some(self.time.0),
                observed: Some(self.observed.0),
                effective_observed: match g {
                    Some(a) => match a.request {
                        TimeReq::Observed(o) => Some(o),
                        TimeReq::Hint { observed, .. } => Some(observed),
                    },
                    None => None,
                },
                system_time_hint: match g {
                    Some(a) => match a.request {
                        TimeReq::Observed(_) => None,
                        TimeReq::Hint { hint, .. } => Some(hint),
                    },
                    None => None,
                },
                system_time_lead: match g { Some(a) => a.lead, None => None },
                ordering_predecessor_time: match g { Some(a) => raw(a.predecessor), None => None },
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GrantedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers(prior)))]
    fn follows(self, prior: Option<Timestamp>) -> bool {
        match (prior, self.predecessor) {
            (Some(t), Some(p)) => t.0 <= p.0,
            (Some(_), None) => false,
            (None, _) => true,
        }
    }

    /// Ungranted decisions sample the clock at the last decision. A
    /// supplied grant instead has to cover that decision exactly as a
    /// replayed frame would, including any intervening clock bounds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == granted_at(head, now, supplied),
    ))]
    fn for_cut(head: TimedCut, now: Timestamp, supplied: Option<Self>) -> Option<Self> {
        let prior = head.predecessor_time();
        match supplied {
            Some(g) if g.follows(prior) => Some(g),
            Some(_) => None,
            None => Some(Self { predecessor: prior, request: TimeReq::Observed(now.0), lead: None }),
        }
    }

    /// The time of a decision at `head`, under the grant it was `supplied` or, without one, a sample of the clock.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match granted_at(head, now, supplied) {
            None => out == Err::<AssignedTime, Ungranted>(Ungranted::Uncovered),
            Some(g) => match g.result() {
                Ok(t) => out matches Ok(assigned) && assigned.from() == g && assigned.at() == t,
                Err(e) => out == Err::<AssignedTime, Ungranted>(Ungranted::Refused(e)),
            },
        },
    ))]
    pub(crate) fn at_head(head: TimedCut, now: Timestamp, supplied: Option<Self>) -> Result<AssignedTime, Ungranted> {
        let grant = match Self::for_cut(head, now, supplied) {
            Some(grant) => grant,
            None => return Err(Ungranted::Uncovered),
        };
        match grant.assigned() {
            Ok(time) => Ok(AssignedTime { grant, time }),
            Err(refusal) => Err(Ungranted::Refused(refusal)),
        }
    }

    /// The adapter can reuse its work only at an adjacent cut, at or
    /// above the snapshot time, and strictly inside the upper deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == {
            let previous = head.basis.version;
            let prior = if previous.0 == 0 { None } else { Some(head.system_time) };
            if previous.0 + 1 != position.0 || !self.covers(prior) { Ok(None) }
            else {
                match self.result() {
                    Err(e) => Err(e),
                    Ok(t) => if snapshot.0 <= t.0 && !(before matches Some(end) && end.0 <= t.0) {
                        Ok(Some(FrameOrder {
                            predecessor_position: previous, predecessor_time: prior, position,
                            time: t, observed, assignment: Some(self),
                        }))
                    } else { Ok(None) },
                }
            }
        },
    ))]
    pub(crate) fn rebound(self, head: TimedCut, position: Version,
        observed: Timestamp, snapshot: Timestamp, before: Option<Timestamp>,
    ) -> Result<Option<FrameOrder>, TimeRefusal> {
        let previous = head.basis.version();
        let prior = head.predecessor_time();
        if previous.0.checked_add(1) != Some(position.0) || !self.follows(prior) {
            return Ok(None);
        }
        let time = self.assigned()?;
        if time.0 < snapshot.0 { return Ok(None); }
        if let Some(end) = before {
            if time.0 >= end.0 { return Ok(None); }
        }
        Ok(Some(FrameOrder {
            predecessor_position: previous, predecessor_time: prior, position,
            time, observed, assignment: Some(self),
        }))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AssignedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(crate) fn time(self) -> Timestamp { self.time }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.from()))]
    pub(crate) fn grant(self) -> GrantedTime { self.grant }

    /// The cut and the census moment of a retired reaction source, a real decision without a Submit frame. It is subject to
    /// the order that a replay checks.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == {
            let time = self.at();
            let moment = match census {
                Some(t) => t,
                None => if time.0 >= floor.0 { time } else { floor },
            };
            if head.basis.version.0 < position && time.0 < i64::MAX
                && (head.basis.version.0 == 0 || head.system_time.0 <= time.0)
                && floor.0 <= moment.0 < i64::MAX {
                Some((TimedCut {
                    basis: rtdb_value::coord::Cut { database: head.basis.database, version: Version(position) },
                    system_time: time,
                }, moment))
            } else { None }
        },
    ))]
    pub(crate) fn retirement(self, head: TimedCut, position: u64,
        floor: Timestamp, census: Option<Timestamp>,
    ) -> Option<(TimedCut, Timestamp)> {
        let time = self.time;
        let cut = TimedCut {
            basis: rtdb_value::coord::Cut::new(head.basis.database_id(), position),
            system_time: time,
        };
        let moment = match census {
            Some(t) => t,
            None => Timestamp(time.0.max(floor.0)),
        };
        if RecordOrder::check(head, position, cut, false, floor, moment).is_none() {
            return None;
        }
        Some((cut, moment))
    }
}

impl FrameOrder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.wire()))]
    pub(crate) fn fields(self) -> OrderFields {
        let (effective_observed, system_time_hint, system_time_lead, ordering_predecessor_time) =
            match self.assignment {
                Some(g) => {
                    let (observed, hint) = match g.request {
                        TimeReq::Observed(o) => (o, None),
                        TimeReq::Hint { hint, observed } => (observed, Some(hint)),
                    };
                    let prior = match g.predecessor { Some(t) => Some(t.0), None => None };
                    (Some(observed), hint, g.lead, prior)
                }
                None => (None, None, None, None),
            };
        OrderFields {
            predecessor_position: Some(self.predecessor_position.0),
            predecessor_time: match self.predecessor_time { Some(t) => Some(t.0), None => None },
            position: Some(self.position.0),
            time: Some(self.time.0),
            observed: Some(self.observed.0),
            effective_observed, system_time_hint, system_time_lead, ordering_predecessor_time,
        }
    }
}

impl OrderFields {
    /// Time refusals without an explicit assignment replay the observed
    /// clock. Ungranted writes and other refusals permit tied batch times.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(o) ==> o.valid(timed_refusal) && o.wire() == self,
            forall|o: FrameOrder| #[trigger] o.wire() == self && o.valid(timed_refusal) ==> out == Some(o),
    ))]
    pub(crate) fn open(self, timed_refusal: bool) -> Option<FrameOrder> {
        let previous = self.predecessor_position?;
        let position = self.position?;
        if previous.checked_add(1) != Some(position) { return None; }
        let prior = match self.predecessor_time { Some(t) => Some(Timestamp(t)), None => None };
        let time = self.time?;
        let observed = self.observed?;
        let assignment = if let Some(sample) = self.effective_observed {
            let request = match self.system_time_hint {
                Some(hint) => TimeReq::Hint { hint, observed: sample },
                None => TimeReq::Observed(sample),
            };
            let g = GrantedTime {
                request, lead: self.system_time_lead,
                predecessor: match self.ordering_predecessor_time {
                    Some(t) => Some(Timestamp(t)),
                    None => None,
                },
            };
            if !g.follows(prior) || g.assigned().ok()?.0 != time { return None; }
            Some(g)
        } else {
            if self.system_time_hint.is_some() || self.system_time_lead.is_some()
                || self.ordering_predecessor_time.is_some()
            {
                return None;
            }
            if timed_refusal {
                if assign(None, self.predecessor_time, TimeReq::Observed(observed)).ok()? != time { return None; }
            } else {
                if time == i64::MAX { return None; }
                if let Some(last) = self.predecessor_time {
                    if time < last { return None; }
                }
            }
            None
        };
        Some(FrameOrder {
            predecessor_position: Version(previous), predecessor_time: prior,
            position: Version(position), time: Timestamp(time), observed: Timestamp(observed), assignment,
        })
    }
}

/// A record follows the database's current cut. The intervening versions
/// may be control records. Only the decision, not a replayed answer, can
/// occupy this position.
pub(crate) struct RecordOrder {
    head: TimedCut,
    receipt: TimedCut,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl RecordOrder {
        pub(crate) closed spec fn pair(&self) -> (TimedCut, TimedCut) { (self.head, self.receipt) }

        #[verifier::type_invariant]
        closed spec fn ordered(&self) -> bool {
            &&& self.head.basis.database == self.receipt.basis.database
            &&& self.head.basis.version.0 < self.receipt.basis.version.0
            &&& self.receipt.system_time.0 < i64::MAX
            &&& self.head.basis.version.0 > 0 ==> self.head.system_time.0 <= self.receipt.system_time.0
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RecordOrder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (!request_only
                && head.basis.database == receipt.basis.database
                && head.basis.version.0 < position && receipt.basis.version.0 == position
                && receipt.system_time.0 < i64::MAX
                && floor.0 <= census.0 < i64::MAX
                && (head.basis.version.0 == 0 || head.system_time.0 <= receipt.system_time.0)),
            out matches Some(o) ==> o.pair() == (head, receipt),
    ))]
    pub(crate) fn check(head: TimedCut, position: u64, receipt: TimedCut, request_only: bool,
        floor: Timestamp, census: Timestamp,
    ) -> Option<Self> {
        if request_only || position <= head.basis.position()
            || !receipt.basis.is_at(head.basis.database_id(), position)
            || receipt.system_time.0 == i64::MAX || census.0 == i64::MAX || census.0 < floor.0
        {
            return None;
        }
        if let Some(t) = head.predecessor_time() {
            if receipt.system_time.0 < t.0 { return None; }
        }
        Some(Self { head, receipt })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.pair().0))]
    pub(crate) fn head(&self) -> TimedCut { self.head }

    /// The cut the record follows and the record's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.pair(),
        out.0.basis.database == out.1.basis.database,
        out.0.basis.version.0 < out.1.basis.version.0,
        out.1.after(out.0),
    ))]
    pub(crate) fn cuts(&self) -> (TimedCut, TimedCut) {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        (self.head, self.receipt)
    }

    /// The decoded frame already establishes adjacency and time order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == {
            let (prior, applied) = self.pair();
            let last = if prior.basis.version.0 == 0 { None } else { Some(prior.system_time) };
            frame.position == applied.basis.version && frame.time == applied.system_time
                && frame.predecessor_time == last
        },
        forall|timed_refusal: bool| #[trigger] frame.valid(timed_refusal) && out ==> {
            let (prior, applied) = self.pair();
            &&& prior.basis.database == applied.basis.database
            &&& prior.basis.version.0 <= frame.predecessor_position.0
            &&& frame.predecessor_position.0 + 1 == applied.basis.version.0
            &&& frame.predecessor_time matches Some(t) ==> t.0 <= applied.system_time.0
        },
    ))]
    pub(crate) fn accepts(&self, frame: FrameOrder) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        if frame.position.0 != self.receipt.basis.position() || frame.time.0 != self.receipt.system_time.0 {
            return false;
        }
        match (frame.predecessor_time, self.head.predecessor_time()) {
            (Some(a), Some(b)) => a.0 == b.0,
            (None, None) => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::Cut;

    fn at(position: u64, time: i64) -> TimedCut {
        TimedCut { basis: Cut::new([2; 16], position), system_time: Timestamp(time) }
    }

    #[test]
    fn retirement_needs_a_real_assignment_even_for_an_earlier_observation() {
        let head = at(4, 17);
        let last = GrantedTime {
            predecessor: Some(Timestamp(i64::MAX - 1)),
            request: TimeReq::Observed(9), lead: None,
        };
        assert_eq!(GrantedTime::at_head(head, Timestamp(9), Some(last)), Err(Ungranted::Refused(TimeRefusal::Exhausted)));
        assert_eq!(GrantedTime::at_head(head, Timestamp::MAX, None), Err(Ungranted::Refused(TimeRefusal::Exhausted)));
        let stale = GrantedTime { predecessor: Some(Timestamp(16)), request: TimeReq::Observed(32), ..last };
        assert_eq!(GrantedTime::at_head(head, Timestamp(32), Some(stale)), Err(Ungranted::Uncovered));
    }

    #[test]
    fn retirement_census_and_receipt_pass_the_same_check_on_replay() {
        let head = at(4, 17);
        let grant = GrantedTime::at_head(head, Timestamp(9), None).unwrap();
        let floor = Timestamp(19);
        let (receipt, census) = grant.retirement(head, 6, floor, None).unwrap();
        assert_eq!((receipt, census), (at(6, 18), floor));
        assert!(RecordOrder::check(head, 6, receipt, false, floor, census).is_some());
        assert_eq!(grant.retirement(head, 6, floor, Some(Timestamp(22))), Some((receipt, Timestamp(22))));
        assert_eq!(grant.retirement(head, 4, floor, None), None);
        assert_eq!(grant.retirement(head, 6, floor, Some(Timestamp(18))), None);
        assert_eq!(grant.retirement(head, 6, floor, Some(Timestamp::MAX)), None);
    }
}
