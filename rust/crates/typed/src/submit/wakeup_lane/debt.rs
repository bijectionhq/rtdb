//! How many wakeup slots of one place are armed and how many have fired.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WakeupDebtSlot {
    Armed(i64),
    Fired,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct WakeupDebtCounts {
    armed: u64,
    fired: u64,
}

/// Outstanding wakeup slots at one captured deadline root.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WakeupDebt {
    counts: WakeupDebtCounts,
    earliest_armed_at_micros: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What one slot adds to the armed count, and to the fired count.
pub open spec fn one_armed(slot: Option<WakeupDebtSlot>) -> int {
    if slot matches Some(WakeupDebtSlot::Armed(_)) { 1 } else { 0 }
}

pub open spec fn one_fired(slot: Option<WakeupDebtSlot>) -> int {
    if slot matches Some(WakeupDebtSlot::Fired) { 1 } else { 0 }
}

/// A slot that is not counted cannot leave the count, and no count passes `u64::MAX`.
pub open spec fn turns(count: u64, leaves: int, enters: int) -> bool {
    0 <= count - leaves && count - leaves + enters <= u64::MAX
}

impl WakeupDebtCounts {
    pub closed spec fn arms(self) -> u64 { self.armed }
    pub closed spec fn fires(self) -> u64 { self.fired }
}

impl WakeupDebt {
    pub closed spec fn of(self) -> WakeupDebtCounts { self.counts }
    pub closed spec fn first(self) -> Option<i64> { self.earliest_armed_at_micros }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WakeupDebtSlot {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self { WakeupDebtSlot::Armed(at) => Some(at), WakeupDebtSlot::Fired => None },
    ))]
    pub fn due(self) -> Option<i64> {
        match self {
            Self::Armed(at) => Some(at),
            Self::Fired => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WakeupDebtCounts {
    /// The counts once a slot leaves state `before` for state `after`. `None` where the counts did not hold `before`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == (turns(self.arms(), one_armed(before), one_armed(after))
                && turns(self.fires(), one_fired(before), one_fired(after))),
            out matches Some(next) ==> {
                &&& next.arms() == self.arms() - one_armed(before) + one_armed(after)
                &&& next.fires() == self.fires() - one_fired(before) + one_fired(after)
            },
    ))]
    pub fn turned(self, before: Option<WakeupDebtSlot>, after: Option<WakeupDebtSlot>) -> Option<Self> {
        let left = match before {
            Some(WakeupDebtSlot::Armed(_)) => Self { armed: self.armed.checked_sub(1)?, fired: self.fired },
            Some(WakeupDebtSlot::Fired) => Self { armed: self.armed, fired: self.fired.checked_sub(1)? },
            None => self,
        };
        match after {
            Some(WakeupDebtSlot::Armed(_)) => Some(Self { armed: left.armed.checked_add(1)?, fired: left.fired }),
            Some(WakeupDebtSlot::Fired) => Some(Self { armed: left.armed, fired: left.fired.checked_add(1)? }),
            None => Some(left),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.arms() > 0)))]
    pub fn has_armed(self) -> bool { self.armed != 0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.arms() == 0 && self.fires() == 0)))]
    pub fn is_empty(self) -> bool { self.armed == 0 && self.fired == 0 }

    /// The debt of these counts beside the first armed due. `None` where one says that a slot is armed and the other that
    /// none is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == ((self.arms() > 0) == (earliest_armed_at_micros is Some)),
            out matches Some(debt) ==> debt.of() == self && debt.first() == earliest_armed_at_micros,
    ))]
    pub fn observation(self, earliest_armed_at_micros: Option<i64>) -> Option<WakeupDebt> {
        if self.has_armed() == earliest_armed_at_micros.is_some() {
            Some(WakeupDebt { counts: self, earliest_armed_at_micros })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WakeupDebt {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of().arms()))]
    pub fn armed(&self) -> u64 { self.counts.armed }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of().fires()))]
    pub fn fired(&self) -> u64 { self.counts.fired }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.first()))]
    pub fn earliest_armed_at_micros(&self) -> Option<i64> { self.earliest_armed_at_micros }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_leaves_only_a_count_that_holds_it() {
        let none = WakeupDebtCounts::default();
        let armed = none.turned(None, Some(WakeupDebtSlot::Armed(7))).unwrap();
        assert_eq!(armed.turned(Some(WakeupDebtSlot::Fired), None), None);
        let fired = armed.turned(Some(WakeupDebtSlot::Armed(7)), Some(WakeupDebtSlot::Fired)).unwrap();
        assert_eq!(fired.observation(Some(7)), None);
        assert_eq!(fired.observation(None).map(|debt| (debt.armed(), debt.fired())), Some((0, 1)));
        assert_eq!(fired.turned(Some(WakeupDebtSlot::Fired), None), Some(none));
    }
}
