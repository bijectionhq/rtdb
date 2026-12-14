//! Time eligibility for retirement on the joint family head.

use rtdb_value::timestamp::Timestamp;

use super::erase_seal::EraseActivation;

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
    pub fn check(self, _active: &EraseActivation) -> Result<RetirementTime, RetirementTimeRefusal> {
        use RetirementTimeRefusal::{InvalidTime, MissingWitness, StillAdmissible, UndeclaredBound};

        let bound = self.declared_bound_micros.ok_or(UndeclaredBound)?;
        let lower = self.witnessed_lower.filter(|time| finite(*time)).ok_or(MissingWitness)?;
        let closure_horizon = horizon(self.closed_at, bound, self.clock_allowance_micros).ok_or(InvalidTime)?;
        let selector_horizon = match self.selector_age {
            SelectorAge::ExactOnly => closure_horizon,
            SelectorAge::DatedUnits { latest_mint } => horizon(latest_mint, bound, 0).ok_or(InvalidTime)?,
        };
        let work_horizon = match self.work_expiry {
            WorkExpiry::NoFreshWork => closure_horizon,
            WorkExpiry::Latest(expiry) if finite(expiry) => expiry,
            WorkExpiry::Latest(_) => return Err(InvalidTime),
        };
        if self.previous_floor.is_some_and(|floor| !finite(floor)) {
            return Err(InvalidTime);
        }
        if lower <= closure_horizon.max(selector_horizon).max(work_horizon) {
            return Err(StillAdmissible);
        }
        let retired_through = self.previous_floor.map_or(lower, |floor| floor.max(lower));
        Ok(RetirementTime { witnessed_lower: lower, retired_through })
    }
}

fn finite(time: Timestamp) -> bool {
    time != Timestamp::MIN && time != Timestamp::MAX
}

fn horizon(origin: Timestamp, bound: u64, allowance: u64) -> Option<Timestamp> {
    if !finite(origin) { return None; }
    let micros = i128::from(origin.0) + i128::from(bound) + i128::from(allowance);
    let time = Timestamp(i64::try_from(micros).ok()?);
    finite(time).then_some(time)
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
