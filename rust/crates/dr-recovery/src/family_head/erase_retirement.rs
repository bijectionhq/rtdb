//! Time eligibility for retirement on the joint family head.

use rtdb_value::timestamp::Timestamp;

use super::{
    erase_seal::EraseActivation,
    retired_floor::{Retirement, RetirementEvidence, judge_retirement, retirement_evidence},
};

#[derive(Clone, Copy)]
pub enum SelectorAge {
    ExactOnly,
    DatedUnits { latest_mint: Timestamp },
}

/// Authenticated exhaustive work coverage for the exact closure.
#[derive(Clone, Copy)]
pub enum WorkExpiry {
    NoFreshWork,
    Latest(Timestamp),
}

/// Opened plan inputs at the exact family retirement predecessor.
pub struct RetirementTimes {
    pub closed_at: Timestamp,
    pub selector_age: SelectorAge,
    pub work_expiry: WorkExpiry,
    pub clock_allowance_micros: u64,
    pub declared_bound_micros: Option<u64>,
    pub witnessed_lower: Option<Timestamp>,
    pub previous_floor: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetirementTimeRefusal {
    UndeclaredBound,
    MissingWitness,
    InvalidTime,
    StillAdmissible,
}

/// Time eligibility consumed by the conditional family retirement transition.
/// The transition also requires the exact terminal purge, pin and guarded reachability evidence.
#[derive(Debug, Eq, PartialEq)]
pub struct RetirementTime {
    witnessed_lower: Timestamp,
    retired_through: Timestamp,
}

impl RetirementTime {
    pub fn witnessed_lower(&self) -> Timestamp { self.witnessed_lower }
    pub fn retired_through(&self) -> Timestamp { self.retired_through }
}

impl RetirementTimes {
    fn evidence(&self) -> Result<(u64, i64), RetirementTimeRefusal> {
        use RetirementTimeRefusal::{MissingWitness, UndeclaredBound};
        match retirement_evidence(self.declared_bound_micros, self.witnessed_lower.map(|time| time.0)) {
            RetirementEvidence::Undeclared => Err(UndeclaredBound),
            RetirementEvidence::Unwitnessed => Err(MissingWitness),
            RetirementEvidence::Ready(bound, lower) => Ok((bound, lower)),
        }
    }

    fn deadlines(&self) -> (Option<i64>, Option<i64>) {
        let mint = match self.selector_age {
            SelectorAge::ExactOnly => None,
            SelectorAge::DatedUnits { latest_mint } => Some(latest_mint.0),
        };
        let work = match self.work_expiry {
            WorkExpiry::NoFreshWork => None,
            WorkExpiry::Latest(expiry) => Some(expiry.0),
        };
        (mint, work)
    }

    pub fn check(self, _active: &EraseActivation) -> Result<RetirementTime, RetirementTimeRefusal> {
        use RetirementTimeRefusal::{InvalidTime, StillAdmissible};
        let (bound, lower) = self.evidence()?;

        let (mint, work) = self.deadlines();
        match judge_retirement(
            self.closed_at.0, self.clock_allowance_micros, bound, mint, work, lower, self.previous_floor.map(|floor| floor.0),
        ) {
            Retirement::Through(through) => Ok(RetirementTime { witnessed_lower: Timestamp(lower), retired_through: Timestamp(through) }),
            Retirement::Invalid => Err(InvalidTime),
            Retirement::StillAdmissible => Err(StillAdmissible),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::family_head::erase_seal::activation_for_test;

    fn times() -> RetirementTimes {
        RetirementTimes {
            closed_at: Timestamp(10), selector_age: SelectorAge::ExactOnly, work_expiry: WorkExpiry::NoFreshWork,
            clock_allowance_micros: 2, declared_bound_micros: Some(5),
            witnessed_lower: Some(Timestamp(18)), previous_floor: None,
        }
    }

    #[test]
    fn retirement_requires_each_horizon_to_be_strictly_behind_the_witness() {
        let active = activation_for_test();
        let at_closure_horizon = RetirementTimes { witnessed_lower: Some(Timestamp(17)), ..times() };
        assert_eq!(at_closure_horizon.check(&active), Err(RetirementTimeRefusal::StillAdmissible));
        let at_mint_horizon = RetirementTimes { selector_age: SelectorAge::DatedUnits { latest_mint: Timestamp(13) }, ..times() };
        assert_eq!(at_mint_horizon.check(&active), Err(RetirementTimeRefusal::StillAdmissible));
        let below_mint_horizon = RetirementTimes { selector_age: SelectorAge::DatedUnits { latest_mint: Timestamp(12) }, ..times() };
        assert!(below_mint_horizon.check(&active).is_ok());
        let at_work_expiry = RetirementTimes { work_expiry: WorkExpiry::Latest(Timestamp(18)), ..times() };
        assert_eq!(at_work_expiry.check(&active), Err(RetirementTimeRefusal::StillAdmissible));
        assert_eq!(times().check(&active).unwrap().retired_through(), Timestamp(18));
    }

    #[test]
    fn retirement_checks_the_bound_before_the_witness_and_keeps_a_zero_bound() {
        let active = activation_for_test();
        let absent = RetirementTimes { declared_bound_micros: None, witnessed_lower: None, ..times() };
        assert_eq!(absent.check(&active), Err(RetirementTimeRefusal::UndeclaredBound));
        for witnessed_lower in [None, Some(Timestamp::MIN), Some(Timestamp(i64::MAX))] {
            let unreadable = RetirementTimes { witnessed_lower, ..times() };
            assert_eq!(unreadable.check(&active), Err(RetirementTimeRefusal::MissingWitness));
        }
        let zero = RetirementTimes { declared_bound_micros: Some(0), witnessed_lower: Some(Timestamp(13)), ..times() };
        assert_eq!(zero.check(&active).unwrap().witnessed_lower(), Timestamp(13));
    }

    #[test]
    fn retirement_time_refuses_unopened_bounds_and_preserves_a_higher_floor() {
        let active = activation_for_test();
        let undeclared = RetirementTimes { declared_bound_micros: None, ..times() };
        assert_eq!(undeclared.check(&active), Err(RetirementTimeRefusal::UndeclaredBound));
        let overflow = RetirementTimes { declared_bound_micros: Some(u64::MAX), ..times() };
        assert_eq!(overflow.check(&active), Err(RetirementTimeRefusal::InvalidTime));
        let no_witness = RetirementTimes { witnessed_lower: Some(Timestamp::MIN), ..times() };
        assert_eq!(no_witness.check(&active), Err(RetirementTimeRefusal::MissingWitness));
        let retired = RetirementTimes { previous_floor: Some(Timestamp(20)), ..times() }.check(&active).unwrap();
        assert_eq!(retired.witnessed_lower(), Timestamp(18));
        assert_eq!(retired.retired_through(), Timestamp(20));
    }
}
