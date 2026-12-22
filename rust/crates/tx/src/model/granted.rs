#![allow(unexpected_cfgs)]

use rtdb_value::{coord::Version, timestamp::Timestamp};

use crate::system_time::{TimeRefusal, TimeReq, assign};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The inputs the sequencer used to assign a decision time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

/// The coordinates that change together when rebinding a prepared submit.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

    impl GrantedTime {
        pub open spec fn result(self) -> Result<Timestamp, TimeRefusal> {
            match crate::system_time::spec_assign(self.lead, raw(self.predecessor), self.request) {
                Ok(t) => Ok(Timestamp(t)),
                Err(fault) => Err(fault),
            }
        }

        pub(crate) open spec fn covers(self, prior: Option<Timestamp>) -> bool {
            match prior {
                Some(t) => self.predecessor matches Some(p) && t.0 <= p.0,
                None => true,
            }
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

impl GrantedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers(prior)))]
    fn follows(self, prior: Option<Timestamp>) -> bool {
        match (prior, self.predecessor) {
            (Some(t), Some(p)) => t.0 <= p.0,
            (Some(_), None) => false,
            (None, _) => true,
        }
    }

    /// The adapter can reuse its work only at an adjacent cut, at or
    /// above the snapshot time, and strictly inside the upper deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == {
            let prior = if previous.0 == 0 { None } else { Some(head) };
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
    pub(crate) fn rebound(self, previous: Version, head: Timestamp, position: Version,
        observed: Timestamp, snapshot: Timestamp, before: Option<Timestamp>,
    ) -> Result<Option<FrameOrder>, TimeRefusal> {
        let prior = if previous.0 == 0 { None } else { Some(head) };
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
