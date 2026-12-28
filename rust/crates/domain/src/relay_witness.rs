//! The origin supplies both endpoints. Each hop advances only the ceiling by a bound on elapsed time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::time::DeadlineVerdict;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn judge_spec(floor: Option<i64>, ceiling: Option<i64>, deadline: i64) -> DeadlineVerdict {
    if floor matches Some(lo) && lo >= deadline { DeadlineVerdict::Past }
    else if ceiling matches Some(hi) && hi < deadline { DeadlineVerdict::NotYet }
    else { DeadlineVerdict::Undetermined }
}

/// The ceiling [`i64::checked_add_unsigned`] returns for `Some(ceiling)` (Lean `Relay.carry`).
// lean-link: peer_expiry = Logkeeper.WitnessedTime.Relay.carry
pub open spec fn carry_spec(ceiling: i64, n: u64) -> Option<i64> {
    if ceiling as int + n as int > i64::MAX as int { None } else { Some((ceiling as int + n as int) as i64) }
}
}

/// The witness a relayed answer carries on the wire (Lean
/// `Logkeeper.WitnessedTime.Relay`): the origin's keeper witness `(floor_us,
/// ceiling_us)` of a round that began after the origin received the request,
/// and the delivery deadline `deadline_us` in keeper time.
///
/// A hop samples its own clock before it sends the request (its anchor) and
/// judges with [`RelayWitness::judge`], given `elapsed_us`, a bound on the true
/// time since its anchor. Only `NotYet` delivers (`Relay.relay_notYet_sound`);
/// a hop that has no witness has nothing to judge and is refused
/// (`Relay.dropped_witness_refused`). A hop forwards the origin's witness
/// unchanged: an outer hop's anchor precedes the inner hop's request, so the
/// witness is fresh for every hop, each carrying it by its own count. No host
/// wall clock is an input.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RelayWitness {
    pub floor_us: i64,
    pub ceiling_us: i64,
    pub deadline_us: i64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RelayWitness {
    /// The origin's witness of a fresh round with the deadline `remaining_us`
    /// after its floor, refused past `i64` (Lean `Relay.cap`: [`i64::checked_add_unsigned`]
    /// of the floor, never of the ceiling). A deadline capped from the floor of
    /// a round that ended by `s` is no later than `s + remaining_us`
    /// (`Relay.cap_le`): an origin never lengthens its own window by putting it
    /// on the wire.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(w) => w.floor_us == floor_us && w.ceiling_us == ceiling_us
                && w.deadline_us as int == floor_us as int + remaining_us as int,
            None => floor_us as int + remaining_us as int > i64::MAX as int,
        },
    ))]
    #[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "A closure would hide the value from its contract."))]
    pub fn capped(floor_us: i64, ceiling_us: i64, remaining_us: u64) -> Option<RelayWitness> {
        match floor_us.checked_add_unsigned(remaining_us) {
            Some(deadline_us) => Some(RelayWitness { floor_us, ceiling_us, deadline_us }),
            None => None,
        }
    }

    /// `Relay.judge`: [`DeadlineVerdict::at`] of the witness carried forward by
    /// `elapsed_us` (Lean `Relay.carry`: the floor unchanged, the ceiling armed
    /// by [`i64::checked_add_unsigned`]). A ceiling carried past `i64` is no ceiling, so it
    /// never judges `NotYet`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == judge_spec(Some(self.floor_us), carry_spec(self.ceiling_us, elapsed_us), self.deadline_us)
    ))]
    pub fn judge(&self, elapsed_us: u64) -> DeadlineVerdict {
        DeadlineVerdict::at(Some(self.floor_us), self.ceiling_us.checked_add_unsigned(elapsed_us), self.deadline_us)
    }

    /// The true time left before the deadline at the carried ceiling, `None`
    /// unless the hop judges `NotYet`. A hop bounds its delivery by a count
    /// that stands for at most this much ([`super::counted_within`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(m) ==> self.floor_us < self.deadline_us
            && self.ceiling_us as int + elapsed_us as int + m as int == self.deadline_us as int && m > 0,
        out is None ==> self.floor_us >= self.deadline_us
            || self.ceiling_us as int + elapsed_us as int >= self.deadline_us as int,
    ))]
    #[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "A closure would hide the value from its contract."))]
    pub fn left_us(&self, elapsed_us: u64) -> Option<u64> {
        match self.judge(elapsed_us) {
            DeadlineVerdict::NotYet => match self.ceiling_us.checked_add_unsigned(elapsed_us) {
                Some(hi) => Some((self.deadline_us as i128 - hi as i128) as u64),
                None => None,
            },
            _ => None,
        }
    }

    /// A catalog `Credential` held across the hop (Lean
    /// `Logkeeper.Catalog.Credential.relay_use_precedes_end`): a lease pending
    /// at its fence `fence_us` (`Lease.pendingAt`, for example a relay peer
    /// certificate's `not_after`), used only while `live` on this witness
    /// carried forward by `elapsed_us` (`Relay.carry`). The answer is the
    /// largest margin `m` at which it is live there: the carried ceiling plus
    /// `m` stays strictly before the fence (`Credential.live_margin_iff`), so
    /// every use within `m` true µs of the judgement precedes every end a
    /// granter's witness decides. `None` when it is not live at margin `0`: no
    /// carried ceiling (a ceiling carried past `i64`) or a fence at or before
    /// it. No host clock reads the fence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(m) ==> carry_spec(self.ceiling_us, elapsed_us) matches Some(hi)
            && hi as int + m as int + 1 == fence_us as int,
        out is None ==> !(carry_spec(self.ceiling_us, elapsed_us) matches Some(hi) && hi < fence_us),
    ))]
    pub fn credential_margin_us(&self, elapsed_us: u64, fence_us: i64) -> Option<u64> {
        match self.ceiling_us.checked_add_unsigned(elapsed_us) {
            Some(hi) => {
                if hi < fence_us {
                    Some((fence_us as i128 - hi as i128 - 1) as u64)
                } else {
                    None
                }
            }
            None => None,
        }
    }

    /// One carried witness bounds both the answer and its authenticating
    /// credential. The answer window is half-open. Even the last instant
    /// of the returned margin is strictly before the credential fence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(m) ==> self.floor_us < self.deadline_us
            && self.ceiling_us as int + (elapsed_us as int) < self.deadline_us as int
            && self.ceiling_us as int + elapsed_us as int + m as int <= self.deadline_us as int
            && self.ceiling_us as int + elapsed_us as int + (m as int) < fence_us as int
            && (self.ceiling_us as int + elapsed_us as int + m as int == self.deadline_us as int
                || self.ceiling_us as int + elapsed_us as int + m as int + 1 == fence_us as int),
        out is None ==> self.floor_us >= self.deadline_us
            || self.ceiling_us as int + elapsed_us as int >= self.deadline_us as int
            || self.ceiling_us as int + elapsed_us as int >= fence_us as int,
    ))]
    pub fn release_margin_us(&self, elapsed_us: u64, fence_us: i64) -> Option<u64> {
        match (self.left_us(elapsed_us), self.credential_margin_us(elapsed_us, fence_us)) {
            (Some(answer), Some(peer)) => Some(if answer <= peer { answer } else { peer }),
            _ => None,
        }
    }

    /// One stream's witnesses, all of rounds begun after the stream's anchor:
    /// the first ceiling and the latest floor ([`meet_ceiling`], [`meet_floor`],
    /// `MeetSound`), and the later frame's deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.floor_us >= self.floor_us && out.floor_us >= later.floor_us,
        out.floor_us == self.floor_us || out.floor_us == later.floor_us,
        out.ceiling_us <= self.ceiling_us && out.ceiling_us <= later.ceiling_us,
        out.ceiling_us == self.ceiling_us || out.ceiling_us == later.ceiling_us,
        out.deadline_us == later.deadline_us,
    ))]
    pub fn meet(&self, later: &RelayWitness) -> RelayWitness {
        let floor_us = if self.floor_us >= later.floor_us { self.floor_us } else { later.floor_us };
        let ceiling_us = if self.ceiling_us <= later.ceiling_us { self.ceiling_us } else { later.ceiling_us };
        RelayWitness { floor_us, ceiling_us, deadline_us: later.deadline_us }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_relay_judges_the_carried_witness_and_refuses_without_a_ceiling() {
        // `Relay.stale_anchor_misjudges` numbers, read with a fresh round: the
        // carried ceiling 0 + 5 is before 7, so the hop may deliver for 2 more µs.
        let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: 7 };
        assert_eq!(wire.judge(5), DeadlineVerdict::NotYet);
        assert_eq!(wire.left_us(5), Some(2));
        assert_eq!(wire.judge(7), DeadlineVerdict::Undetermined);
        assert_eq!(wire.left_us(7), None);
        // `Relay.future_floor_misjudges`: a floor at or after the deadline is past.
        assert_eq!(RelayWitness { floor_us: 9, ceiling_us: 0, deadline_us: 7 }.judge(5), DeadlineVerdict::Past);
        // `Relay.dropped_witness_refused`: a ceiling carried out of range is none.
        assert_eq!(RelayWitness { floor_us: 0, ceiling_us: i64::MAX, deadline_us: i64::MAX }.judge(1), DeadlineVerdict::Undetermined);
        assert_eq!(DeadlineVerdict::at(Some(0), None, 7), DeadlineVerdict::Undetermined);
    }

    #[test]
    fn release_is_bounded_by_both_ends_and_refuses_equality() {
        let wire = RelayWitness { floor_us: 0, ceiling_us: 1, deadline_us: 10 };
        assert_eq!(wire.release_margin_us(4, 8), Some(2));
        assert_eq!(wire.release_margin_us(4, 20), Some(5));
        assert_eq!(wire.release_margin_us(4, 5), None);
        assert_eq!(wire.release_margin_us(9, 20), None);
        assert_eq!(wire.release_margin_us(u64::MAX, i64::MAX), None);
    }

    #[test]
    fn a_credential_is_live_on_the_carried_witness_by_its_largest_margin() {
        // `Catalog.Credential.Independence` numbers: round [0, 0], carried by 5 µs, fence 10.
        let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: 7 };
        assert_eq!(wire.credential_margin_us(5, 10), Some(4));
        assert_eq!(wire.credential_margin_us(9, 10), Some(0));
        // At the fence on the carried ceiling the credential is not live, whatever a host clock reads.
        assert_eq!(wire.credential_margin_us(10, 10), None);
        assert_eq!(wire.credential_margin_us(0, i64::MIN), None);
        // A ceiling carried past `i64` is no ceiling: nothing is live.
        let late = RelayWitness { floor_us: 0, ceiling_us: i64::MAX, deadline_us: i64::MAX };
        assert_eq!(late.credential_margin_us(1, i64::MAX), None);
        assert_eq!(late.credential_margin_us(0, i64::MAX), None);
        let wide = RelayWitness { floor_us: i64::MIN, ceiling_us: i64::MIN, deadline_us: 0 };
        assert_eq!(wide.credential_margin_us(0, i64::MAX), Some(u64::MAX - 1));
    }

    #[test]
    fn a_capped_deadline_is_the_floor_plus_the_window() {
        assert_eq!(RelayWitness::capped(10, 12, 30), Some(RelayWitness { floor_us: 10, ceiling_us: 12, deadline_us: 40 }));
        assert_eq!(RelayWitness::capped(i64::MAX, i64::MAX, 1), None);
    }

    #[test]
    fn a_stream_keeps_its_first_ceiling_and_latest_floor() {
        let first = RelayWitness { floor_us: 1, ceiling_us: 3, deadline_us: 30 };
        let later = RelayWitness { floor_us: 20, ceiling_us: 25, deadline_us: 50 };
        assert_eq!(first.meet(&later), RelayWitness { floor_us: 20, ceiling_us: 3, deadline_us: 50 });
    }
}
