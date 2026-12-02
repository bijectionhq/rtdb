use crate::policy_rules::{Decision, choose};
use crate::port::{Guard, Pos, TenureKind};

pub use crate::policy_rules::{accurate_clock_sample, handoff_observed, member_reachable};
pub use crate::port::Plan;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Release<A> {
    pub at: Pos,
    pub to: Option<A>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation<A> {
    pub preferred: Option<bool>,
    pub active: bool,
    pub holding: bool,
    pub view_tenure: Option<TenureKind>,
    pub released: Option<Release<A>>,
    pub retiring: bool,
    pub me: A,
}

pub fn plan<A: Eq>(observation: &Observation<A>, quiet_ms: u64) -> Plan<A> {
    let expected = observation
        .released
        .as_ref()
        .filter(|release| release.to.as_ref().is_none_or(|to| to == &observation.me))
        .map(|release| release.at.0);
    match choose(
        observation.active,
        observation.holding,
        observation.preferred == Some(true),
        observation.preferred == Some(false),
        observation.retiring,
        expected,
        matches!(observation.view_tenure, Some(TenureKind::Custody)),
    ) {
        Decision::Stay => Plan::Stay,
        Decision::Quiet => Plan::Claim {
            guard: Guard::Quiet { ms: quiet_ms },
            expect: None,
        },
        Decision::Direct { expect } => Plan::Claim {
            guard: Guard::None,
            expect: expect.map(Pos),
        },
        Decision::Release { retire } => Plan::Release { to: None, retire },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addressed_release_preserves_cut_only_for_its_recipient() {
        let mut observation = Observation {
            preferred: Some(true),
            active: true,
            holding: false,
            view_tenure: Some(TenureKind::Writer),
            released: Some(Release {
                at: Pos(9),
                to: Some(3),
            }),
            retiring: false,
            me: 3,
        };
        assert_eq!(
            plan(&observation, 3_000),
            Plan::Claim {
                guard: Guard::None,
                expect: Some(Pos(9))
            }
        );
        observation.me = 4;
        assert_eq!(
            plan(&observation, 3_000),
            Plan::Claim {
                guard: Guard::Quiet { ms: 3_000 },
                expect: None
            }
        );
        observation.view_tenure = Some(TenureKind::Custody);
        assert_eq!(
            plan(&observation, 3_000),
            Plan::Claim {
                guard: Guard::None,
                expect: None
            }
        );
    }

    #[test]
    fn inactive_and_idle_holders_do_not_schedule_work() {
        let mut observation = Observation {
            active: false,
            preferred: Some(true),
            holding: false,
            view_tenure: None,
            released: None,
            retiring: false,
            me: 1,
        };
        assert_eq!(plan(&observation, 3_000), Plan::Stay);
        observation.active = true;
        observation.holding = true;
        assert_eq!(plan(&observation, 3_000), Plan::Stay);
        observation.preferred = Some(false);
        assert_eq!(
            plan(&observation, 3_000),
            Plan::Release {
                to: None,
                retire: false
            }
        );
    }
}
