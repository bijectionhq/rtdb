//! A relay hop's instance of Logkeeper's witnessed time (Lean `Logkeeper.WitnessedTime.Relay`).
//!
//! A relayed answer carries the origin's keeper witness on the wire ([`RelayWitness`]): the witness of a round that
//! began after the origin received the request, and the delivery deadline capped from its floor. A hop samples its own
//! clock before it sends the request (its anchor, `logkeeper_effects::RelayAnchor`). At any later instant it judges the
//! witness carried forward by the true time its count since the anchor can stand for ([`elapsed_bound_us`], X-5),
//! and may deliver only for a count within the true time left ([`hop_allowance`]). No host wall clock is an input:
//! X-19 is not a premise of the hop's judgement, which rests on the wire carrying the origin's witness.
//!
//! The judgement of one witness and the arithmetic of rates are Logkeeper's (`logkeeper_law::{judge_witness,
//! rate_max_elapsed_us, counted_within_us}`). RTDB owns the witness that crosses a hop, the rate X-5 admits and the units.

#[path = "relay_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relay_step;
#[path = "relay_witness.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relay_witness;
use relay_step as step;

use std::time::Duration;

pub use relay_witness::RelayWitness;

fn micros_up(counted: Duration) -> u64 {
    step::counted_us(counted.as_secs(), counted.subsec_nanos())
}

/// The slowest rate Premise ledger X-5 admits a host's monotonic clock, two thirds of true time, as Logkeeper's rate
/// bound: `1_000_000 - 333_334 = 666_666` counted µs per true million, just under two thirds, so a count never stands
/// for less true time than it may have taken.
pub const HOST_SLOWEST_RATE_PPM: u32 = 333_334;

/// The true time, µs, that `counted` on this host's clock can stand for (X-5), rounded up; `None` past `u64` µs.
pub fn elapsed_bound_us(counted: Duration) -> Option<u64> {
    logkeeper_law::rate_max_elapsed_us(micros_up(counted), HOST_SLOWEST_RATE_PPM)
}

fn available_us(true_us: u64) -> Option<u64> {
    logkeeper_law::counted_within_us(step::after_handoff(true_us)?, HOST_SLOWEST_RATE_PPM)
}

/// The longest count after reserving the final pause in true time.
pub fn counted_within(true_us: u64) -> Option<Duration> {
    available_us(true_us).map(Duration::from_micros)
}

/// The one hop judgement: `witness` carried forward by what `counted` since the hop's anchor can stand for, judged by
/// [`RelayWitness::judge`], and the count the hop may still deliver for. `None` unless the verdict
/// is `NotYet` (`Relay.relay_notYet_sound`): a past, undetermined or unreadable judgement delivers nothing.
pub fn hop_allowance(witness: &RelayWitness, counted: Duration) -> Option<Duration> {
    let remaining = witness.left_us(elapsed_bound_us(counted)?)?;
    step::positive(available_us(remaining)?).map(Duration::from_micros)
}

/// A catalog `Credential` held across the hop (Lean `Logkeeper.Catalog.Credential.relay_use_precedes_end`): a lease
/// pending at `fence_us` (a relay peer certificate's `not_after`, µs since the Unix epoch), live on the same carried
/// witness that judges the answer ([`RelayWitness::release_margin_us`]). The count the hop may still use it for:
/// within both the answer window and the largest margin it is live by, counted at the slowest rate X-5 admits.
/// A zero count or either expired end refuses release.
pub fn release_allowance(witness: &RelayWitness, counted: Duration, fence_us: i64) -> Option<Duration> {
    let joint = witness.release_margin_us(elapsed_bound_us(counted)?, fence_us)?;
    step::positive(available_us(joint)?).map(Duration::from_micros)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exactly_one_handoff_leaves_no_delivery_window() {
        assert_eq!(step::after_handoff(999), None);
        assert_eq!(step::after_handoff(1_000), Some(0));
        assert_eq!(step::after_handoff(1_001), Some(1));
        assert_eq!(step::after_handoff(u64::MAX), Some(u64::MAX - 1_000));
        assert_eq!(step::positive(0), None);
        assert_eq!(step::positive(1), Some(1));
        assert_eq!(step::positive(u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn relay_rounding_is_up_to_whole_microseconds_at_carries_and_overflow() {
        for counted in [
            Duration::ZERO, Duration::from_nanos(1), Duration::from_nanos(1_000),
            Duration::new(1, 999_999_999), Duration::from_micros(u64::MAX),
            Duration::from_micros(u64::MAX) + Duration::from_nanos(1), Duration::MAX,
        ] {
            let rounded_up = counted.as_nanos().div_ceil(1_000).min(u128::from(u64::MAX));
            assert_eq!(u128::from(micros_up(counted)), rounded_up);
        }
    }

    #[test]
    fn a_hop_delivers_only_for_a_count_within_the_carried_window() {
        // Round [0, 0]: floor 0, ceiling 0, deadline 30 s. After 3 s counted the carried ceiling is 4.5 s.
        let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: 30_000_000 };
        let allowance = hop_allowance(&wire, Duration::from_secs(3)).unwrap();
        assert!(elapsed_bound_us(Duration::from_secs(3)).unwrap() + elapsed_bound_us(allowance).unwrap() <= 30_000_000);
        assert_eq!(hop_allowance(&wire, Duration::from_secs(20)), None);
    }

    #[test]
    fn a_relay_that_forwards_past_the_keeper_deadline_is_refused_whatever_its_wall_clock_says() {
        // Scenario 2: the origin's floor is already past the deadline; no count makes it deliverable.
        let late = RelayWitness { floor_us: 40_000_000, ceiling_us: 41_000_000, deadline_us: 35_000_000 };
        assert_eq!(late.judge(0), logkeeper_law::DeadlineVerdict::Past);
        assert_eq!(hop_allowance(&late, Duration::ZERO), None);
    }

    /// History 3: the peer certificate expires at true time 10 s. Round [0, 0], counted 3 s (4.5 s carried): the
    /// credential is live for a count that stands for under 5.5 s. Counted 7 s (10.5 s carried) it is not live, whatever
    /// a slow host wall clock would say of `not_after`.
    #[test]
    fn a_peer_certificate_is_judged_on_the_carried_witness_not_the_wall_clock() {
        let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
        let not_after = 10_000_000;
        let allowance = release_allowance(&wire, Duration::from_secs(3), not_after).unwrap();
        assert!(elapsed_bound_us(Duration::from_secs(3)).unwrap() + elapsed_bound_us(allowance).unwrap() < not_after as u64);
        assert_eq!(release_allowance(&wire, Duration::from_secs(7), not_after), None);
        assert_eq!(release_allowance(&wire, Duration::ZERO, 0), None);
    }

    #[test]
    fn release_refuses_either_equality_and_is_limited_by_the_earlier_end() {
        let wire = RelayWitness { floor_us: 0, ceiling_us: 5, deadline_us: 1_015 };
        assert_eq!(release_allowance(&wire, Duration::ZERO, 5), None);
        assert_eq!(release_allowance(&wire, Duration::ZERO, 6), None);
        assert_eq!(release_allowance(&wire, Duration::ZERO, 1_006), None);
        assert_eq!(release_allowance(&wire, Duration::ZERO, 1_010), Some(Duration::from_micros(2)));
        assert_eq!(release_allowance(&wire, Duration::ZERO, 1_025), Some(Duration::from_micros(6)));
        let tight = RelayWitness { deadline_us: 1_005, ..wire };
        assert_eq!(hop_allowance(&tight, Duration::ZERO), None);
        assert_eq!(release_allowance(&tight, Duration::ZERO, i64::MAX), None);
        let at_end = RelayWitness { ceiling_us: 1_015, ..wire };
        assert_eq!(release_allowance(&at_end, Duration::ZERO, 1_025), None);
    }

    #[test]
    fn a_count_stands_for_at_least_itself_and_at_most_one_and_a_half_times() {
        let counted = Duration::from_secs(2);
        let bound = elapsed_bound_us(counted).unwrap();
        assert!(bound >= 3_000_000 && bound <= 3_000_010);
        assert!(counted_within(3_000_000).unwrap() <= Duration::from_secs(2));
    }
}
