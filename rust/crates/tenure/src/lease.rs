use std::time::Duration;

pub const DEFAULT_WINDOW: Duration = Duration::from_secs(30);
pub const DEFAULT_RATE_ERROR_PPM: u32 = 1_000;
pub const DEFAULT_ERASURE_DEADLINE: Duration = Duration::from_secs(120);
use crate::activation_rules::{drained, fresh};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binding<I> {
    Default,
    Multi(I),
}

#[derive(Debug, PartialEq, Eq)]
pub struct LedgerRead<I, S> {
    pub incarnation: I,
    pub version: u64,
    pub armed: S,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Lease<I, S> {
    requested_at: Duration,
    window: Duration,
    check_binding: bool,
    ledger: LedgerRead<I, S>,
    ancestors: Vec<LedgerRead<I, S>>,
}

impl<I, S> Lease<I, S> {
    pub fn is_valid(&self, now: Duration) -> bool {
        valid(self.requested_at, now, self.window)
    }

    pub fn ledger(&self) -> &LedgerRead<I, S> {
        &self.ledger
    }

    pub fn ancestors(&self) -> &[LedgerRead<I, S>] {
        &self.ancestors
    }
}

pub fn valid(requested_at: Duration, now: Duration, window: Duration) -> bool {
    fresh(requested_at.as_nanos(), now.as_nanos(), window.as_nanos())
}

#[must_use]
pub enum RenewPlan<'a, I> {
    Reuse,
    Read(Renewal<'a, I>),
}

pub struct Renewal<'a, I> {
    requested_at: Duration,
    window: Duration,
    incarnation: &'a I,
    ancestors: &'a [I],
    check_binding: bool,
}

pub fn renew_plan<'a, I: Eq, S>(
    current: Option<&Lease<I, S>>,
    requested_at: Duration,
    window: Duration,
    incarnation: &'a I,
    ancestors: &'a [I],
    check_binding: bool,
) -> RenewPlan<'a, I> {
    match current {
        Some(lease)
            if lease.window == window
                && lease.check_binding == check_binding
                && &lease.ledger.incarnation == incarnation
                && lease
                    .ancestors
                    .iter()
                    .map(|read| &read.incarnation)
                    .eq(ancestors)
                && valid(lease.requested_at, requested_at, window) =>
        {
            RenewPlan::Reuse
        }
        _ => RenewPlan::Read(Renewal {
            requested_at,
            window,
            incarnation,
            ancestors,
            check_binding,
        }),
    }
}

impl<'a, I: Eq> Renewal<'a, I> {
    pub fn incarnation(&self) -> &'a I {
        self.incarnation
    }

    pub fn ancestors(&self) -> &'a [I] {
        self.ancestors
    }

    pub fn check_binding(&self) -> bool {
        self.check_binding
    }

    pub fn complete<S>(
        self,
        ledger: LedgerRead<I, S>,
        ancestors: Vec<LedgerRead<I, S>>,
        binding: Binding<I>,
        now: Duration,
    ) -> Option<Lease<I, S>> {
        let binding_matches = match binding {
            Binding::Default => !self.check_binding,
            Binding::Multi(incarnation) => self.check_binding && &incarnation == self.incarnation,
        };
        if !binding_matches
            || &ledger.incarnation != self.incarnation
            || !ancestors
                .iter()
                .map(|read| &read.incarnation)
                .eq(self.ancestors)
            || !valid(self.requested_at, now, self.window)
        {
            return None;
        }
        Some(Lease {
            requested_at: self.requested_at,
            window: self.window,
            check_binding: self.check_binding,
            ledger,
            ancestors,
        })
    }
}

pub fn drain_elapsed(
    closure_seen: Duration,
    now: Duration,
    window: Duration,
    rho_ppm: u32,
) -> bool {
    drained(
        closure_seen.as_nanos(),
        now.as_nanos(),
        window.as_nanos(),
        rho_ppm,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(incarnation: u64) -> LedgerRead<u64, ()> {
        LedgerRead {
            incarnation,
            version: 1,
            armed: (),
        }
    }

    #[test]
    fn lease_expiry_uses_request_time_including_read_delay() {
        let grace = Duration::from_secs(1);
        let RenewPlan::Read(renewal) =
            renew_plan::<u64, ()>(None, Duration::ZERO, grace, &1, &[], false)
        else {
            panic!("initial renewal requires reads");
        };
        assert_eq!(
            renewal.complete(read(1), vec![], Binding::Default, grace),
            None
        );
        assert!(valid(
            Duration::ZERO,
            grace - Duration::from_nanos(1),
            grace
        ));
        assert!(!valid(Duration::ZERO, grace, grace));
        assert!(!valid(grace, Duration::ZERO, grace));
    }

    #[test]
    fn multi_renewal_requires_current_binding_and_every_ancestor() {
        let plan =
            || renew_plan::<u64, ()>(None, Duration::ZERO, DEFAULT_WINDOW, &1, &[2, 3], true);
        let RenewPlan::Read(renewal) = plan() else {
            unreachable!()
        };
        assert_eq!(
            renewal.complete(read(1), vec![read(2)], Binding::Multi(1), Duration::ZERO),
            None
        );
        let RenewPlan::Read(renewal) = plan() else {
            unreachable!()
        };
        assert_eq!(
            renewal.complete(
                read(1),
                vec![read(2), read(3)],
                Binding::Multi(4),
                Duration::ZERO
            ),
            None
        );
        let RenewPlan::Read(renewal) = plan() else {
            unreachable!()
        };
        let lease = renewal
            .complete(
                read(1),
                vec![read(2), read(3)],
                Binding::Multi(1),
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!(lease.ancestors().len(), 2);
        assert!(matches!(
            renew_plan(
                Some(&lease),
                Duration::ZERO,
                DEFAULT_WINDOW,
                &1,
                &[2, 3],
                true
            ),
            RenewPlan::Reuse
        ));
    }

    #[test]
    fn drain_rounds_up_and_refuses_invalid_rate_or_regressed_clock() {
        let window = Duration::from_secs(30);
        let bound = Duration::from_nanos(30_060_060_061);
        assert!(!drain_elapsed(
            Duration::ZERO,
            bound - Duration::from_nanos(1),
            window,
            1_000
        ));
        assert!(drain_elapsed(Duration::ZERO, bound, window, 1_000));
        assert!(drain_elapsed(
            Duration::ZERO,
            Duration::MAX,
            Duration::MAX,
            0
        ));
        assert!(!drain_elapsed(
            Duration::ZERO,
            Duration::MAX,
            window,
            1_000_000
        ));
        assert!(!drain_elapsed(
            Duration::from_nanos(1),
            Duration::ZERO,
            Duration::ZERO,
            0
        ));
    }
}
